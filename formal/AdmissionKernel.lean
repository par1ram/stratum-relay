import Std
namespace Admission
def token : Nat := 1000000000

-- The two expressions compiled into the data path have both a natural-number
-- interpretation and a Rust renderer. Callers constrain arithmetic ranges.
inductive NExpr where
  | var (name : String)
  | unit
  | add (a b : NExpr)
  | mul (a b : NExpr)
  | min (a b : NExpr)

def NExpr.eval (v : String → Nat) : NExpr → Nat
  | .var name => v name
  | .unit => token
  | .add a b => a.eval v + b.eval v
  | .mul a b => a.eval v * b.eval v
  | .min a b => Nat.min (a.eval v) (b.eval v)

def NExpr.rust : NExpr → String
  | .var name => name
  | .unit => "TOKEN"
  | .add a b => "(" ++ a.rust ++ " + " ++ b.rust ++ ")"
  | .mul a b => a.rust ++ " * " ++ b.rust
  | .min a b => a.rust ++ ".min(" ++ b.rust ++ ")"

def refillExpr : NExpr := .min (.add (.var "credit") (.mul (.var "rate") (.var "elapsed")))
                                (.mul (.var "burst") .unit)
def occupiedExpr : NExpr := .add (.var "used") (.var "cost")

def refill (burst rate elapsed credit : Nat) : Nat :=
  refillExpr.eval (fun | "burst" => burst | "rate" => rate | "elapsed" => elapsed | _ => credit)

def canReserve (used cost cap : Nat) : Bool :=
  decide (occupiedExpr.eval (fun | "used" => used | _ => cost) ≤ cap)

def rustKernel : String := String.intercalate "\n" [
  "// Generated from formal/AdmissionKernel.lean. Run formal/check.sh to verify.",
  "pub(crate) const TOKEN: u128 = " ++ toString token ++ ";", "",
  "pub(crate) fn refill(burst: u128, rate: u128, elapsed: u128, credit: u128) -> u128 {",
  "    " ++ refillExpr.rust, "}", "",
  "pub(crate) fn can_reserve(used: u128, cost: u128, cap: u128) -> bool {",
  "    " ++ occupiedExpr.rust ++ " <= cap", "}"]
end Admission

def main : IO Unit := IO.println Admission.rustKernel
