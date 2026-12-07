import Lean
import AdmissionKernel

namespace Admission

-- Integer credits match the Rust bucket: one TCP attempt costs 10^9 units,
-- a nanosecond earns rate units, and idle time can fill at most burst tokens.


def step (burst rate elapsed credit : Nat) : Nat × Nat :=
  let available := refill burst rate elapsed credit
  if token ≤ available then (1, available - token) else (0, available)

theorem step_accounting (burst rate elapsed credit : Nat) :
    let s := step burst rate elapsed credit
    s.1 * token + s.2 ≤ credit + rate * elapsed ∧ s.2 ≤ burst * token := by
  change (let available := min (credit + rate * elapsed) (burst * token); let s := if token ≤ available then (1, available - token) else (0, available); s.1 * token + s.2 ≤ credit + rate * elapsed ∧ s.2 ≤ burst * token)
  dsimp only
  have hr := Nat.min_le_left (credit + rate * elapsed) (burst * token)
  have hc := Nat.min_le_right (credit + rate * elapsed) (burst * token)
  split <;> simp only [Nat.one_mul, Nat.zero_mul, Nat.zero_add] <;> omega

def run (burst rate credit : Nat) : List Nat → Nat × Nat
  | [] => (0, credit)
  | elapsed :: rest =>
    let next := step burst rate elapsed credit
    let tail := run burst rate next.2 rest
    (next.1 + tail.1, tail.2)

theorem run_accounting (burst rate credit : Nat) (intervals : List Nat) :
    let outcome := run burst rate credit intervals
    outcome.1 * token + outcome.2 ≤ credit + rate * intervals.sum := by
  induction intervals generalizing credit with
  | nil => simp [run]
  | cons elapsed rest ih =>
    have hs := (step_accounting burst rate elapsed credit).1
    have ht := ih (step burst rate elapsed credit).2
    dsimp only at hs ht ⊢
    simp only [run, Nat.add_mul, List.sum_cons, Nat.mul_add]
    omega

-- Includes the initial burst and any subsequent interval beginning with the
-- allowed maximum credit. Time is elapsed monotonic time between checks.
theorem dial_window_bound (burst rate credit : Nat) (intervals : List Nat)
    (initial : credit ≤ burst * token) :
    (run burst rate credit intervals).1 * token ≤ burst * token + rate * intervals.sum := by
  have h := run_accounting burst rate credit intervals
  dsimp only at h
  omega

inductive Operation where
  | reserve (amount : Nat)
  | release (amount : Nat)

def occupancy (cap used : Nat) : Operation → Nat
  | .reserve amount => if canReserve used amount cap then used + amount else used
  | .release amount => used - amount

theorem reservations_within_capacity (cap used : Nat) (ops : List Operation)
    (initial : used ≤ cap) : ops.foldl (occupancy cap) used ≤ cap := by
  induction ops generalizing used with
  | nil => exact initial
  | cons op rest ih =>
    apply ih
    cases op with
    | reserve n =>
      change (if decide (used + n ≤ cap) = true then used + n else used) ≤ cap
      simp only [decide_eq_true_eq]
      split <;> assumption
    | release n => exact Nat.le_trans (Nat.sub_le used n) initial

-- The correspondence between an active route and its unique live reservation,
-- and the configured maximum of each physical source, are hypotheses.
theorem actual_within_capacity (sessions : List (Nat × Nat)) (cap : Nat)
    (bounded : ∀ s ∈ sessions, s.1 ≤ s.2)
    (reserved : (sessions.map Prod.snd).sum ≤ cap) :
    (sessions.map Prod.fst).sum ≤ cap := by
  suffices (sessions.map Prod.fst).sum ≤ (sessions.map Prod.snd).sum from
    Nat.le_trans this reserved
  clear reserved
  induction sessions with
  | nil => simp
  | cons session rest ih =>
    have head := bounded session (by simp)
    have tail := ih (fun s hs => bounded s (List.mem_cons_of_mem _ hs))
    simpa using Nat.add_le_add head tail

-- A credit spent in the measurement window was granted in its extended window.
theorem credit_window (issued spent start window lifetime : Nat)
    (afterIssue : issued ≤ spent) (fresh : spent < issued + lifetime)
    (inWindow : start ≤ spent ∧ spent ≤ start + window) :
    start - lifetime ≤ issued ∧ issued ≤ start + window := by omega

theorem spent_within_grants (grants : List (Nat × Nat)) (limit : Nat)
    (once : ∀ g ∈ grants, g.1 ≤ g.2) (budget : (grants.map Prod.snd).sum ≤ limit) :
    (grants.map Prod.fst).sum ≤ limit :=
  actual_within_capacity grants limit once budget

theorem refill_fits_u128 (rate elapsed credit : Nat)
    (hr : rate ≤ 65536) (ht : elapsed < 2^64 * token)
    (hc : credit ≤ 65536 * token) : credit + rate * elapsed < 2^128 := by
  have h := Nat.mul_le_mul hr (Nat.le_of_lt ht)
  simp [token] at h hc
  omega

-- Times are in a common monotonic model. A lease is anchored to the start
-- of the RPC, including on renewal. Delivery of a late reply adds no time.
structure Grant where
  sent : Nat
  issued : Nat
  ordered : sent ≤ issued

theorem no_double_use_after_expiry (g : Grant) (oldUse newUse useTTL holdTTL slack : Nat)
    (margin : useTTL + slack ≤ holdTTL)
    (live : oldUse < g.sent + useTTL + slack)
    (reused : g.issued + holdTTL ≤ newUse) : oldUse < newUse := by
  have h := g.ordered
  omega

-- Includes a reply already in flight when the old authority goes away.
-- Slack bounds relative drift / delayed local enforcement in the model.
theorem restart_fences_all_old_grants (grants : List Grant)
    (boot newUse useTTL holdTTL slack : Nat)
    (singleAuthority : ∀ g ∈ grants, g.issued ≤ boot)
    (drained : boot + holdTTL ≤ newUse) (margin : useTTL + slack ≤ holdTTL) :
    ∀ g ∈ grants, ∀ oldUse < g.sent + useTTL + slack, oldUse < newUse := by
  intro g member oldUse live
  have stop := singleAuthority g member
  apply no_double_use_after_expiry g oldUse newUse useTTL holdTTL slack margin live
  omega

-- Free credit excludes all token reservations. At the dispatch deadline
-- both raw credit and reserved debt decrease by the same amount. A matured
-- reservation therefore adds no free credit. Refill may saturate.
inductive DispatchWindow : Nat → Nat → Nat → Nat → Prop where
  | start (free) : DispatchWindow free free 0 0
  | refill {first free earned granted} (trace : DispatchWindow first free earned granted)
      (increment limit : Nat) (bounded : increment ≤ limit) :
      DispatchWindow first (free + increment) (earned + limit) granted
  | issue {first free earned granted} (trace : DispatchWindow first free earned granted)
      (hasToken : token ≤ free) :
      DispatchWindow first (free - token) earned (granted + 1)
  | mature {first free earned granted} (trace : DispatchWindow first free earned granted) :
      DispatchWindow first free earned granted

theorem dispatch_accounting {first free earned granted : Nat}
    (trace : DispatchWindow first free earned granted) :
    granted * token + free ≤ first + earned := by
  induction trace with
  | start => simp
  | refill trace inc limit bounded ih => omega
  | issue trace held ih => simp only [Nat.add_mul, Nat.one_mul]; omega
  | mature trace ih => exact ih

theorem starts_with_delayed_dispatch {first free earned grants held starts burst : Nat}
    (trace : DispatchWindow first free earned grants)
    (initial : held * token + first ≤ burst * token)
    (uniqueStart : starts ≤ held + grants) :
    starts * token ≤ burst * token + earned := by
  have spent := dispatch_accounting trace
  have counted := Nat.mul_le_mul_right token uniqueStart
  rw [Nat.add_mul] at counted
  omega

open Lean in
run_cmd do
  let allowed := #[``propext, ``Classical.choice, ``Quot.sound]
  for name in #[``step_accounting, ``run_accounting, ``dial_window_bound,
                ``reservations_within_capacity, ``actual_within_capacity, ``credit_window,
                ``spent_within_grants, ``refill_fits_u128, ``no_double_use_after_expiry,
                ``restart_fences_all_old_grants, ``dispatch_accounting, ``starts_with_delayed_dispatch] do
    let used ← collectAxioms name
    for ax in used do
      unless allowed.contains ax do
        throwError "unexpected axiom in {name}: {ax}"
    logInfo m!"checked {name}, axioms {used}"

end Admission
