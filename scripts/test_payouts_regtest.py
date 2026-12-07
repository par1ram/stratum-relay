#!/usr/bin/env python3
"""Exercise the payout API, crash recovery and reorgs against an isolated Bitcoin Core regtest."""

import argparse
import concurrent.futures
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from decimal import Decimal


def relay_cli(args):
    """Pass through to real bitcoin-cli and pause one accepted send before replying to the relay."""
    cli = os.environ["STRATUM_REGTEST_REAL_CLI"]
    if args[-1] != "sendrawtransaction":
        os.execv(cli, [cli, *args])
    journal = Path(os.environ["STRATUM_REGTEST_OBSERVER"])
    data = sys.stdin.buffer.read()
    result = subprocess.run([cli, *args], input=data, capture_output=True, timeout=20)
    raw = bytes.fromhex(data.splitlines()[0].decode("ascii"))
    with (journal / "attempts").open("a") as out:
        print(hashlib.sha256(raw).hexdigest(), file=out)
    if result.returncode == 0 and (journal / "pause").exists():
        # This file appears only after Core has responded. The test stops the relay here.
        (journal / "accepted").write_bytes(result.stdout)
        parent = os.getppid()
        deadline = time.monotonic() + 15
        while (journal / "pause").exists() and os.getppid() == parent and time.monotonic() < deadline:
            time.sleep(0.02)
    sys.stderr.buffer.write(result.stderr)
    sys.stdout.buffer.write(result.stdout)
    return result.returncode


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(process, *, crash=False):
    if process.poll() is None:
        if crash:
            process.kill()
        else:
            process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def wait_until(predicate):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.04)
    raise TimeoutError("regtest condition did not become true in time")


def run(root, binary, core_bin):
    datadir = root / "bitcoin"
    datadir.mkdir(mode=0o700)
    cli = core_bin / "bitcoin-cli"
    rpc_port = free_port()
    rpc_args = [str(cli), f"-datadir={datadir}", "-regtest", f"-rpcport={rpc_port}"]

    def rpc(method, *args, wallet=None):
        opts = [f"-rpcwallet={wallet}"] if wallet else []
        raw = subprocess.check_output([*rpc_args, *opts, method, *map(str, args)], text=True, timeout=20)
        text = raw.strip()
        try:
            return json.loads(text, parse_float=Decimal)
        except ValueError:
            return text

    with (root / "log").open("ab", buffering=0) as log, contextlib.ExitStack() as processes:
        core = subprocess.Popen([core_bin / "bitcoind", f"-datadir={datadir}", "-regtest",
                                 f"-rpcport={rpc_port}", "-server", "-listen=0", "-connect=0",
                                 "-dnsseed=0", "-discover=0", "-fixedseeds=0"], stdout=log, stderr=log)
        processes.callback(stop, core)
        subprocess.run([*rpc_args, "-rpcwait", "-rpcwaittimeout=15", "getblockchaininfo"],
                       check=True, stdout=subprocess.DEVNULL, timeout=20)
        assert rpc("getblockchaininfo")["chain"] == "regtest"
        rpc("createwallet", "treasury")
        rpc("createwallet", "recipient")
        miner = rpc("getnewaddress", wallet="treasury")
        dest = rpc("getnewaddress", wallet="recipient")
        rpc("generatetoaddress", 101, miner)

        port = free_port()
        operator, source = secrets.token_hex(32), secrets.token_hex(32)
        (root / "operator").write_text(operator)
        (root / "source").write_text(source)
        cfg = root / "payouts.toml"
        cfg.write_text(f'''listen = "127.0.0.1:{port}"
journal = "ledger.wal"
operator_token_file = "operator"
network = "regtest"
min_payout_sats = 1000
reconcile_interval_secs = 86400

[addresses]
alice = "{dest}"
[sources]
rig = "source"
[wallet]
cli = {json.dumps(str(Path(__file__).resolve()))}
datadir = {json.dumps(str(datadir))}
name = "treasury"
rpc_port = {rpc_port}
fee_sat_vb = 2
max_fee_sats = 2000
confirmations = 2
''')
        url = f"http://127.0.0.1:{port}"
        wallet_env = {
            **os.environ, "STRATUM_REGTEST_REAL_CLI": str(cli), "STRATUM_REGTEST_OBSERVER": str(root),
        }
        ledger = root / "ledger.wal"

        def api(path, body=None, *, token=operator, status=200):
            headers = {"Authorization": f"Bearer {token}"}
            if body is not None:
                headers["Content-Type"] = "application/json"
            data = None if body is None else json.dumps(body).encode()
            request = urllib.request.Request(url + "/api/" + path, headers=headers, data=data)
            try:
                reply = urllib.request.urlopen(request, timeout=20)
            except urllib.error.HTTPError as err:
                reply = err
            with reply:
                response = reply.read().decode()
                assert reply.status == status, (path, reply.status, response)
                return json.loads(response)

        def start():
            proc = subprocess.Popen([binary, "payouts", cfg], stdout=log, stderr=log, env=wallet_env)
            processes.callback(stop, proc)

            def ready():
                if proc.poll() is not None:
                    raise RuntimeError(f"relay exited with status {proc.returncode}")
                try:
                    api("overview")
                    return True
                except urllib.error.URLError:
                    return False

            wait_until(ready)
            return proc

        def must_refuse_start():
            result = subprocess.run([binary, "payouts", cfg], env=wallet_env, capture_output=True,
                                    timeout=20, text=True)
            assert result.returncode != 0, "server accepted unsafe journal"
            return result.stderr

        must_refuse_start()
        assert not ledger.exists()
        subprocess.run([binary, "payouts-init", cfg], env=wallet_env, check=True, timeout=20)
        relay = start()
        day, start_time = "2024-01-02", 1704153600
        batch = {"sequence": 1, "shares": [{"id": "rig/1", "account": "alice", "pool": "regtest",
                 "submitted_at": start_time + 600, "difficulty": "2", "outcome": "accepted"}],
                 "sealed_through": day}
        policy = {"day": day, "pool_fee_bps": 0, "epochs": [{"start": start_time,
                  "network_difficulty": "10000", "subsidy_sats": 5_000_000_000}], "blocks": [
                  {"height": n, "header_time": start_time + n * 600, "fees_sats": 0,
                   "subsidy_sats": 5_000_000_000} for n in range(1, 8)]}
        api("overview", token=source, status=401)
        api("settlements", policy, status=409)
        ack = api("sources/rig", batch, token=source)
        assert api("sources/rig", batch, token=source) == ack
        assert api("settlements", policy)["accounts"]["alice"]["net_sats"] == 1_000_000
        order = {"id": "p1", "account": "alice", "address": dest, "amount_sats": "90000"}
        assert api("payouts", order)["state"] == "queued"
        assert api("payouts", order)["state"] == "queued"

        def balance(reserved, paid):
            data = api("overview")
            [account] = data["accounts"]
            assert account["available_sats"] == str(1_000_000 - reserved - paid), account
            assert account["reserved_sats"] == str(reserved) and account["paid_sats"] == str(paid), account
            [payment] = data["payouts"]
            assert payment["id"] == "p1" and "raw" not in payment
            return payment

        def step(state, status=200):
            return api("payouts/p1/process", {"expected_state": state}, status=status)

        assert balance(90_000, 0)["state"] == "queued"
        # A valid, fully committed old file: no checksum error, but it no longer has the txid.
        before_signature = ledger.read_bytes()
        prepared = step("queued")
        assert prepared["state"] == "prepared"
        txid = prepared["txid"]
        assert rpc("getrawmempool") == []
        step("queued", status=409)
        stop(relay, crash=True)
        relay = start()
        assert balance(90_000, 0) == prepared
        (root / "pause").touch()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            call = pool.submit(step, "prepared")
            try:
                wait_until(lambda: (root / "accepted").exists() or call.done())
                if call.done():
                    raise AssertionError(f"send returned before injected crash: {call.result()}")
                assert (root / "accepted").read_text().strip() == txid
                assert rpc("getrawmempool") == [txid]
                stop(relay, crash=True)
            finally:
                (root / "pause").unlink(missing_ok=True)
            try:
                call.result(timeout=5)
                raise AssertionError("crashed HTTP request unexpectedly returned")
            except (http.client.RemoteDisconnected, ConnectionResetError, urllib.error.URLError):
                pass
        relay = start()
        assert balance(90_000, 0) == prepared
        assert step("prepared")["state"] == "broadcast"
        observed = (root / "attempts").read_text().splitlines()
        raw = bytes.fromhex(rpc("gettransaction", txid, wallet="recipient")["hex"])
        assert observed == [hashlib.sha256(raw).hexdigest()] * 2, observed
        assert rpc("getrawmempool") == [txid]
        [first_block] = rpc("generatetoaddress", 1, miner)
        assert step("broadcast")["state"] == "broadcast"
        rpc("generatetoaddress", 1, miner)
        assert step("broadcast")["state"] == "confirmed"
        assert balance(0, 90_000)["txid"] == txid
        assert rpc("getreceivedbyaddress", dest, 2, wallet="recipient") == Decimal("0.00090000")
        rpc("invalidateblock", first_block)
        assert rpc("gettransaction", txid, wallet="recipient")["confirmations"] == 0
        assert step("confirmed")["state"] == "broadcast"
        assert balance(90_000, 0)["txid"] == txid
        # A distinct coinbase script ensures the regenerated block differs from the invalidated one.
        fork_miner = rpc("getnewaddress", wallet="treasury")
        fork_blocks = rpc("generatetoaddress", 2, fork_miner)
        assert step("broadcast")["state"] == "confirmed"
        assert balance(0, 90_000)["txid"] == txid
        assert rpc("getreceivedbyaddress", dest, 2, wallet="recipient") == Decimal("0.00090000")

        # Check rollback against Core before introducing an independent competing treasury spend.
        stop(relay)
        complete_journal = ledger.read_bytes()
        ledger.write_bytes(before_signature)
        error = must_refuse_start()
        assert "outgoing transaction absent from journal" in error, error
        ledger.write_bytes(complete_journal)
        cfg.write_text(cfg.read_text().replace("reconcile_interval_secs = 86400", "reconcile_interval_secs = 1"))
        start()
        assert balance(0, 90_000)["txid"] == txid

        def wait_for_state(state):
            wait_until(lambda: api("overview")["payouts"][0]["state"] == state)

        # A competing block spends the original inputs. Do not issue a replacement payment.
        rpc("invalidateblock", fork_blocks[0])
        original = rpc("decoderawtransaction", raw.hex())
        inputs = [{"txid": entry["txid"], "vout": entry["vout"]} for entry in original["vin"]]
        previous = []
        for outpoint in inputs:
            coin = rpc("gettxout", outpoint["txid"], outpoint["vout"], "false")
            previous.append({**outpoint, "scriptPubKey": coin["scriptPubKey"]["hex"],
                             "amount": str(coin["value"])})
        value = sum(entry["value"] for entry in original["vout"]) - Decimal("0.00001000")
        conflicting = rpc("createrawtransaction", json.dumps(inputs), json.dumps({miner: str(value)}))
        signed = rpc("signrawtransactionwithwallet", conflicting, json.dumps(previous), wallet="treasury")
        assert signed["complete"]
        conflict_block = rpc("generateblock", miner, json.dumps([signed["hex"]]))["hash"]
        assert rpc("gettransaction", txid, wallet="treasury")["confirmations"] < 0
        wait_for_state("review")
        assert balance(90_000, 0)["txid"] == txid
        assert (root / "attempts").read_text().splitlines() == observed
        rpc("invalidateblock", conflict_block)
        rpc("reconsiderblock", fork_blocks[0])
        wait_for_state("confirmed")
        assert balance(0, 90_000)["txid"] == txid
        assert rpc("getreceivedbyaddress", dest, 2, wallet="recipient") == Decimal("0.00090000")
        print("PASS: sequenced source, 1,000,000 sat earned, 90,000 sat reserved, "
              "two crashes, two byte-identical broadcasts, one recipient payment, "
              "reorg, rollback refusal and automatic conflicting transaction review/recovery.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/stratum-relay"))
    parser.add_argument("--core-bin", type=Path, help="directory containing bitcoind and bitcoin-cli")
    opts = parser.parse_args()
    choices = sorted(Path("target/bitcoin-test-tools").glob("bitcoin-*/bin"))
    core_bin = opts.core_bin or (choices[-1] if choices else None)
    if not core_bin or not all((core_bin / name).is_file() for name in ("bitcoind", "bitcoin-cli")):
        parser.error("supply --core-bin with a Bitcoin Core installation")
    if not opts.binary.is_file():
        parser.error("build stratum-relay first or supply --binary")
    with tempfile.TemporaryDirectory(prefix="stratum-payout-regtest-") as tmp:
        root = Path(tmp)
        try:
            run(root, opts.binary.resolve(), core_bin.resolve())
        except Exception:
            log = root / "log"
            if log.exists():
                print(log.read_text(errors="replace")[-2000:], file=sys.stderr)
            raise


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1].startswith("-datadir="):
        sys.exit(relay_cli(sys.argv[1:]))
    main()
