import Kernel
import Lean.Util.CollectAxioms
import Lean.Elab.Command

namespace Relay

def cost (l r : Int) := magnitude l + magnitude r

theorem conservation (l r n : Int) :
    (project l r n).1 + (project l r n).2 = l + r := by
  change (l - n) + (r + n) = l + r
  omega

theorem gain_exact (l r n : Int) :
    gain l r n = cost l r - cost (project l r n).1 (project l r n).2 := by rfl

theorem improves_iff (l r n : Int) :
    0 < gain l r n ↔ cost (project l r n).1 (project l r n).2 < cost l r := by
  rw [gain_exact]; omega

-- One action can be a single transfer or an exchange in opposite directions.
-- Its net is forward - backward. The network can commit the legs separately.
theorem exchange_net (l r forward backward : Int) :
    project (project l r forward).1 (project l r forward).2 (-backward) =
    project l r (forward - backward) := by
  change (l - forward - -backward, r + forward + -backward) =
    (l - (forward - backward), r + (forward - backward))
  congr 1 <;> omega

inductive Accepted : (Int × Int) → (Int × Int) → Prop where
  | stop (p) : Accepted p p
  | move (l r n) {out} (improves : gain l r n > 0)
      (rest : Accepted (project l r n) out) : Accepted (l, r) out

theorem batch_invariant {first last} (steps : Accepted first last) :
    last.1 + last.2 = first.1 + first.2 ∧ cost last.1 last.2 ≤ cost first.1 first.2 := by
  induction steps with
  | stop p => exact ⟨rfl, Int.le_refl _⟩
  | move l r n ok _ ih =>
    have h := (improves_iff l r n).mp ok
    exact ⟨ih.1.trans (conservation l r n), Int.le_trans ih.2 (Int.le_of_lt h)⟩

theorem audit_exchange :
    gain 20 (-20) 80 ≤ 0 ∧ gain 20 (-20) (-60) ≤ 0 ∧
    gain 20 (-20) (80 - 60) > 0 ∧ project 20 (-20) (80 - 60) = (0, 0) := by decide

-- Mathematical contract of the half-tolerance guard band. The second bound
-- is a premise about measurement, not an assumption checked by the relay.
theorem true_rate_in_band (actual estimated target band tolerance : Int)
    (margin : 2 * band ≤ tolerance)
    (estimate : target - band ≤ estimated ∧ estimated ≤ target + band)
    (noise : estimated - band ≤ actual ∧ actual ≤ estimated + band) :
    target - tolerance ≤ actual ∧ actual ≤ target + tolerance := by omega

-- Two true rates may produce the same finite share trace. Any deterministic
-- estimator of that trace produces a single value; it cannot satisfy both
-- error guarantees if the rates are farther apart than twice the tolerance.
theorem indistinguishable_rates {Trace : Type} (estimate : Trace → Int)
    (trace : Trace) (lo hi tolerance : Int) (gap : 2 * tolerance < hi - lo) :
    ¬ ((lo - tolerance ≤ estimate trace ∧ estimate trace ≤ lo + tolerance) ∧
        (hi - tolerance ≤ estimate trace ∧ estimate trace ≤ hi + tolerance)) := by omega

private theorem mag_bound (v b : Int) (h : -b ≤ v ∧ v ≤ b) :
    0 ≤ magnitude v ∧ magnitude v ≤ b := by unfold magnitude; split <;> omega

-- Covers 128 instances of 65,536 sessions. cluster_arithmetic_bounds below
-- derives this guard from the integer image of the Rust f64 admission check.
def bound : Int := 10^37
def fits128 (x : Int) := -(2^127) ≤ x ∧ x < 2^127
theorem kernel_fits_i128 (l r n : Int)
    (hl : -bound ≤ l ∧ l ≤ bound) (hr : -bound ≤ r ∧ r ≤ bound)
    (hn : -bound ≤ n ∧ n ≤ bound) :
    fits128 (l - n) ∧ fits128 (r + n) ∧ fits128 (magnitude l + magnitude r) ∧
    fits128 (magnitude (l-n) + magnitude (r+n)) ∧ fits128 (gain l r n) := by
  have a := mag_bound l bound hl
  have b := mag_bound r bound hr
  have c := mag_bound (l-n) (2*bound) (by omega)
  have d := mag_bound (r+n) (2*bound) (by omega)
  change _ ∧ _ ∧ _ ∧ _ ∧ fits128 (magnitude l + magnitude r - (magnitude (l-n) + magnitude (r+n)))
  unfold fits128 bound at *
  omega

-- The Rust job prefix packs a u64 session and a u64 route epoch before
-- formatting it as hexadecimal. This is the unbounded arithmetic equivalent.
def generation (session epoch : Nat) := session * 2^64 + epoch
theorem generation_injective (s t e f : Nat) (he : e < 2^64) (hf : f < 2^64)
    (same : generation s e = generation t f) : s = t ∧ e = f := by
  unfold generation at same
  omega

-- Global form for any number of pools. The two changed entries can be at
-- arbitrary positions; their signed net can point in either direction.
def fleetCost (pools : List Int) : Int := (pools.map magnitude).sum

inductive FleetStep : List Int → List Int → Prop where
  | transfer (pre mid post : List Int) (l r n : Int) (ok : 0 < gain l r n) :
      FleetStep (pre ++ [l] ++ mid ++ [r] ++ post)
                (pre ++ [(project l r n).1] ++ mid ++ [(project l r n).2] ++ post)

theorem fleet_step {before after} (step : FleetStep before after) :
    after.sum = before.sum ∧ fleetCost after < fleetCost before := by
  cases step with
  | transfer pre mid post l r n ok =>
    have h := (improves_iff l r n).mp ok
    have hc := conservation l r n
    simp only [cost] at h
    simp [fleetCost, List.sum_append]
    omega

inductive FleetRun : List Int → List Int → Prop where
  | stop (s) : FleetRun s s
  | next {s m t} : FleetStep s m → FleetRun m t → FleetRun s t

theorem fleet_run {s t} (run : FleetRun s t) :
    t.sum = s.sum ∧ fleetCost t ≤ fleetCost s := by
  induction run with
  | stop s => exact ⟨rfl, Int.le_refl _⟩
  | next step _ ih =>
    obtain ⟨h, c⟩ := fleet_step step
    exact ⟨ih.1.trans h, Int.le_trans ih.2 (Int.le_of_lt c)⟩

-- For a fixed forward worker, the best return worker can be found by
-- examining the two neighbors of the midpoint in the sorted return rates.
private theorem error_identity (s d n : Int) :
    magnitude (s - n) + magnitude (n - d) = max (magnitude (s - d)) (magnitude (2*n - (s+d))) := by
  simp only [magnitude, Int.max_def]
  repeat' split
  all_goals omega

theorem midpoint_optimal (s d x y : Int)
    (closer : magnitude (2*x - (s+d)) ≤ magnitude (2*y - (s+d))) :
    gain s (-d) y ≤ gain s (-d) x := by
  have hx := error_identity s d x
  have hy := error_identity s d y
  have hm : max (magnitude (s-d)) (magnitude (2*x-(s+d))) ≤
            max (magnitude (s-d)) (magnitude (2*y-(s+d))) := by
    simp only [Int.max_def]; split <;> split <;> omega
  change magnitude s + magnitude (-d) - (magnitude (s-y) + magnitude (-d+y))
       ≤ magnitude s + magnitude (-d) - (magnitude (s-x) + magnitude (-d+x))
  have ey : -d+y = y-d := by omega
  have ex : -d+x = x-d := by omega
  rw [ey, ex]
  omega

-- Model of the first-work timer: acknowledgements arm it only once. An
-- arbitrary sequence of accepted authorizations and side traffic cannot
-- postpone the deadline. EOF/cancellation and real-time scheduling are
-- exercised by the Rust TCP tests.
inductive BeforeJob where
  | unarmed | waiting (deadline : Nat) | working
deriving DecidableEq

inductive Event where | authorized | other | validJob
def observe (state : BeforeJob) (event : Event) (now budget : Nat) : BeforeJob :=
  match state, event with
  | _, .validJob => .working
  | .unarmed, .authorized => .waiting (now + budget)
  | s, _ => s

theorem first_job_deadline (deadline budget : Nat) (traffic : List (Event × Nat))
    (noJob : ∀ entry ∈ traffic, entry.1 ≠ .validJob) :
    traffic.foldl (fun s entry => observe s entry.1 entry.2 budget) (.waiting deadline) =
      .waiting deadline := by
  induction traffic with
  | nil => rfl
  | cons head tail ih =>
    have headOk := noJob head (by simp)
    have tailOk : ∀ e ∈ tail, e.1 ≠ .validJob := fun e he => noJob e (by simp [he])
    obtain ⟨event, now⟩ := head
    cases event <;> simp_all [observe]

-- The pipelined replay allocates 32 consecutive IDs per window starting
-- at 3. Even if the miner reused IDs, the relay's pending keys are unique.
theorem replay_ids_unique (batch other offset slot : Nat) (ha : offset < 32) (hb : slot < 32)
    (same : batch*32 + 3 + offset = other*32 + 3 + slot) :
    batch = other ∧ offset = slot := by omega

-- At the dialing boundary the whole resolved list is validated once,
-- and the same list is passed to the socket API.
def checkedPeers {Addr : Type} (isSelf : Addr → Bool) (peers : List Addr) : List Addr :=
  if peers.any isSelf then [] else peers

theorem no_self_peer {Addr : Type} (isSelf : Addr → Bool) (peers : List Addr) (p : Addr)
    (dialed : p ∈ checkedPeers isSelf peers) : isSelf p = false := by
  unfold checkedPeers at dialed
  split at dialed
  · simp at dialed
  · rename_i h
    have clean : peers.any isSelf = false := by simpa using h
    simpa using (List.any_eq_false.mp clean p dialed)

-- One entry models one minimum-difficulty ACK in wire order. Save only
-- accepted values. This property also holds for an arbitrary value type.
def applyMinimum {α : Type} (previous : α) (ack : Bool × α) : α :=
  if ack.1 then ack.2 else previous

theorem last_accepted_minimum {α : Type} (previous value : α)
    (earlier later : List (Bool × α)) (rejected : ∀ a ∈ later, a.1 = false) :
    (earlier ++ [(true, value)] ++ later).foldl applyMinimum previous = value := by
  simp only [List.foldl_append, List.foldl_cons, List.foldl_nil, applyMinimum, ite_true]
  induction later with
  | nil => rfl
  | cons head tail ih =>
    have h := rejected head (by simp)
    have t : ∀ a ∈ tail, a.1 = false := fun a ha => rejected a (by simp [ha])
    simpa [List.foldl, applyMinimum, h] using ih t

-- The recovery reader either queues complete frames within its capacity or
-- ends the session. A witnessed EOF wins permanently in this model.
def bufferFrame {Frame : Type} (cap : Nat) (queue : Option (List Frame))
    (input : Option Frame) : Option (List Frame) :=
  match queue, input with
  | some q, some f => if q.length < cap then some (q ++ [f]) else none
  | _, _ => none

theorem recovery_bound {Frame : Type} (cap : Nat) (q : Option (List Frame))
    (input : Option Frame) (out : List Frame) (ok : bufferFrame cap q input = some out) :
    out.length ≤ cap := by
  cases q <;> cases input <;> simp [bufferFrame] at ok
  obtain ⟨withinLimit, rfl⟩ := ok
  simp only [List.length_append, List.length_cons, List.length_nil]
  omega

theorem eof_releases {Frame : Type} (cap : Nat) (q : Option (List Frame))
    (later : List (Option Frame)) :
    (none :: later).foldl (bufferFrame cap) q = none := by
  have closed : ∀ (tail : List (Option Frame)), tail.foldl (bufferFrame cap) none = none := by
    intro tail
    induction tail with
    | nil => rfl
    | cons hd tl ih => simpa [List.foldl, bufferFrame] using ih
  cases q <;> simpa [List.foldl, bufferFrame] using closed later

-- The extended-channel prefix and zero padding published in V1 coinbase1
-- must reconstruct the exact bytes hashed by the pool for SubmitSharesExtended.
theorem translated_coinbase (headBytes authorityNonce minerNonce tailBytes : List UInt8)
    (padding : Nat) :
    ((headBytes ++ authorityNonce ++ List.replicate padding 0) ++ minerNonce) ++ tailBytes =
      headBytes ++ authorityNonce ++ (List.replicate padding 0 ++ minerNonce) ++ tailBytes := by
  simp [List.append_assoc]

-- Each entry is one replica's signed deviation from its own target and
-- its absolute error budget, in integer H/s. Budgets add even if errors align.
theorem shard_error_bound (nodes : List (Int × Int))
    (localBound : ∀ p ∈ nodes, -p.2 ≤ p.1 ∧ p.1 ≤ p.2) :
    -(nodes.map Prod.snd).sum ≤ (nodes.map Prod.fst).sum ∧
      (nodes.map Prod.fst).sum ≤ (nodes.map Prod.snd).sum := by
  induction nodes with
  | nil => simp
  | cons p tail ih =>
    have current := localBound p (by simp)
    have rest := ih (fun q h => localBound q (by simp [h]))
    simp only [List.map_cons, List.sum_cons]
    omega

-- Projected loads already include pending upstream moves. The two targets
-- belong to the fleet; they are subtracted once after summing all owners.
def aggregate (node remote target : Int × Int) : Int × Int :=
  (node.1 + remote.1 - target.1, node.2 + remote.2 - target.2)

theorem cluster_projection (node remote target : Int × Int) (net : Int) :
    aggregate (project node.1 node.2 net) remote target =
      project (aggregate node remote target).1 (aggregate node remote target).2 net := by
  change (node.1 - net + remote.1 - target.1, node.2 + net + remote.2 - target.2) =
    (node.1 + remote.1 - target.1 - net, node.2 + remote.2 - target.2 + net)
  congr 1 <;> omega

-- pre, mid and post are the fixed excesses of all other pools. The source
-- and destination can occupy any two distinct positions in the fleet.
private def replacePair (pre mid post : List Int) (p : Int × Int) : List Int :=
  pre ++ [p.1] ++ mid ++ [p.2] ++ post

theorem cluster_move_exact (pre mid post : List Int) (node remote target : Int × Int)
    (net : Int) :
    let before := aggregate node remote target
    let after := aggregate (project node.1 node.2 net) remote target
    let old := replacePair pre mid post before
    let new := replacePair pre mid post after
    new.sum = old.sum ∧ fleetCost old - fleetCost new = gain before.1 before.2 net := by
  dsimp only
  rw [cluster_projection, gain_exact]
  have h := conservation (aggregate node remote target).1 (aggregate node remote target).2 net
  simp [replacePair, fleetCost, List.sum_append, cost]
  omega

theorem cluster_exchange_exact (pre mid post : List Int) (node remote target : Int × Int)
    (forward backward : Int) :
    let first := project node.1 node.2 forward
    let after := aggregate (project first.1 first.2 (-backward)) remote target
    let before := aggregate node remote target
    let old := replacePair pre mid post before
    let new := replacePair pre mid post after
    new.sum = old.sum ∧ fleetCost old - fleetCost new =
      gain before.1 before.2 (forward - backward) := by
  dsimp only
  rw [exchange_net]
  exact cluster_move_exact pre mid post node remote target (forward - backward)

-- For a reporting node, grants cost one slot per single move and two per
-- exchange. Nat subtraction has the same saturation at zero as Rust usize.
inductive Reservation where | move | exchange
def Reservation.slots : Reservation → Nat | .move => 1 | .exchange => 2

def grantCount (free : Nat) : List Reservation → Nat
  | [] => 0
  | a :: rest =>
    if a.slots ≤ free then a.slots + grantCount (free - a.slots) rest
    else grantCount free rest

theorem grant_count_bounded (actions : List Reservation) (free : Nat) :
    grantCount free actions ≤ free := by
  induction actions generalizing free with
  | nil => simp [grantCount]
  | cons a rest ih =>
    simp only [grantCount]
    split
    · have h := ih (free - a.slots)
      omega
    · exact ih free

-- Reservations for other owners and this owner's actual pending count are
-- disjoint, complete and current in this snapshot. No second writer may
-- grant against the same free slots before this reservation is published.
theorem cluster_reservation_limit (peers : List Nat) (pending cap : Nat)
    (actions : List Reservation) :
    let used := peers.sum + pending
    let added := grantCount (cap - used) actions
    (used ≤ cap → used + added ≤ cap) ∧ (cap ≤ used → added = 0) := by
  dsimp only
  have h := grant_count_bounded actions (cap - (peers.sum + pending))
  omega

-- Exact integer represented by the binary64 literal 1e30. Endpoints admitted
-- by the Rust checks can round to this number, slightly above decimal 10^30.
def maxInputHps : Int := 1000000000000000019884624838656

theorem cluster_arithmetic_bounds (sessions : Nat) (poolLoad total target net : Int)
    (count : sessions ≤ 128 * 65536)
    (mass : 0 ≤ poolLoad ∧ poolLoad ≤ total ∧ total ≤ (sessions : Int) * maxInputHps)
    (fixedOrRemainder : 0 ≤ target ∧ (target ≤ maxInputHps ∨ target ≤ total))
    (moveOrSwap : -maxInputHps ≤ net ∧ net ≤ maxInputHps) :
    -(bound : Int) ≤ poolLoad - target ∧ poolLoad - target ≤ bound ∧
    -bound ≤ net ∧ net ≤ bound ∧ fits128 (64 * maxInputHps) ∧
    fits128 (2 * net) ∧ fits128 (2 * bound) := by
  unfold bound maxInputHps fits128 at *
  omega

-- Model the sequence gate for a single live process incarnation. Once the
-- lease expires the coordinator forgets this history, exactly as in Rust.
def acceptedReports (last : Nat) : List Nat → List Nat
  | [] => []
  | x :: xs => if last < x then x :: acceptedReports x xs else acceptedReports last xs

theorem reports_newer (last : Nat) (xs : List Nat) (n : Nat)
    (h : n ∈ acceptedReports last xs) : last < n := by
  induction xs generalizing last with
  | nil => simp [acceptedReports] at h
  | cons x tail ih =>
    simp only [acceptedReports] at h
    split at h
    · rename_i hx
      rcases List.mem_cons.mp h with eq | later
      · omega
      · exact Nat.lt_trans hx (ih x later)
    · exact ih last h

theorem reports_once_per_lease (last : Nat) (xs : List Nat) :
    (acceptedReports last xs).Nodup := by
  induction xs generalizing last with
  | nil => simp [acceptedReports]
  | cons x tail ih =>
    simp only [acceptedReports]
    split
    · exact List.nodup_cons.mpr ⟨fun h => Nat.lt_irrefl x (reports_newer x tail x h), ih x⟩
    · exact ih last

-- Check dependencies, including private lemmas, rather than relying on a
-- textual search for unfinished proofs.
open Lean in
run_cmd do
  let allowed := #[``propext, ``Classical.choice, ``Quot.sound]
  for name in #[``conservation, ``gain_exact, ``improves_iff, ``exchange_net, ``batch_invariant,
                ``audit_exchange, ``true_rate_in_band, ``indistinguishable_rates,
                ``kernel_fits_i128, ``generation_injective, ``fleet_step, ``fleet_run,
                ``midpoint_optimal, ``first_job_deadline, ``replay_ids_unique,
                ``no_self_peer, ``last_accepted_minimum, ``recovery_bound, ``eof_releases,
                ``translated_coinbase, ``shard_error_bound, ``cluster_projection,
                ``cluster_move_exact, ``cluster_exchange_exact, ``grant_count_bounded,
                ``cluster_reservation_limit, ``cluster_arithmetic_bounds,
                ``reports_newer, ``reports_once_per_lease] do
    let used ← collectAxioms name
    for ax in used do
      unless allowed.contains ax do
        throwError "unexpected axiom in {name}: {ax}"
    logInfo m!"checked {name}, axioms {used}"

end Relay
