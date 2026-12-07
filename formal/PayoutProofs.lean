import Std

/- A single account after settling its daily FPPS statement. All quantities are satoshis.
   Confirmation loss moves a payment back into reserve. Updating the same payment
   repeatedly has the same balance impact as updating it once. -/
namespace Payout

inductive State where
  | queued | prepared | broadcast | review | confirmed | cancelled
  deriving DecidableEq

def reserved (amount : Nat) : State → Nat
  | .confirmed | .cancelled => 0
  | _ => amount

def paid (amount : Nat) : State → Nat
  | .confirmed => amount
  | _ => 0

def available (earned otherReserved otherPaid amount : Nat) (s : State) : Nat :=
  earned - (otherReserved + reserved amount s) - (otherPaid + paid amount s)

theorem reserve_within_balance (earned held sent amount : Nat)
    (h₁ : held + sent ≤ earned) (h₂ : amount ≤ earned - held - sent) :
    held + amount + sent ≤ earned := by omega

theorem paid_or_held_once (amount : Nat) (s : State) (h : s ≠ .cancelled) :
    reserved amount s + paid amount s = amount := by
  cases s <;> simp_all [reserved, paid]

theorem active_transitions_preserve_available (earned held sent amount : Nat)
    (s t : State) (hs : s ≠ .cancelled) (ht : t ≠ .cancelled) :
    available earned held sent amount s = available earned held sent amount t := by
  have a := paid_or_held_once amount s hs
  have b := paid_or_held_once amount t ht
  unfold available
  omega

theorem cancellation_releases_exactly_the_reserve (earned held sent amount : Nat)
    (h : held + amount + sent ≤ earned) :
    available earned held sent amount .cancelled =
      available earned held sent amount .queued + amount := by
  simp [available, reserved, paid]
  omega

end Payout
