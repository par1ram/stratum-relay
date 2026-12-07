import Std

/- The same arithmetic expressions are interpreted over mathematical integers
   for proofs and rendered as the Rust expressions compiled into the relay. -/
namespace Relay

inductive Expr where
  | left | right | net
  | add (a b : Expr) | sub (a b : Expr) | abs (a : Expr)
deriving Repr

def magnitude (v : Int) : Int := if v < 0 then -v else v

def Expr.eval (left right net : Int) : Expr → Int
  | .left => left
  | .right => right
  | .net => net
  | .add a b => a.eval left right net + b.eval left right net
  | .sub a b => a.eval left right net - b.eval left right net
  | .abs a => magnitude (a.eval left right net)

def afterLeft  : Expr := .sub .left .net
def afterRight : Expr := .add .right .net
def errorCost (a b : Expr) : Expr := .add (.abs a) (.abs b)
def improvement : Expr := .sub (errorCost .left .right) (errorCost afterLeft afterRight)

def project (l r n : Int) : Int × Int :=
  (afterLeft.eval l r n, afterRight.eval l r n)

def gain (l r n : Int) : Int := improvement.eval l r n

-- Binary operators associate to the left in Rust. Parenthesize their right
-- operands when those operands are themselves arithmetic expressions.
def Expr.rust (e : Expr) (nestedRight : Bool := false) : String :=
  let group := fun (s : String) => if nestedRight then "(" ++ s ++ ")" else s
  match e with
  | .left => "left"
  | .right => "right"
  | .net => "net"
  | .add a b => group (a.rust ++ " + " ++ b.rust true)
  | .sub a b => group (a.rust ++ " - " ++ b.rust true)
  | .abs a => "i128::abs(" ++ a.rust ++ ")"

def rustKernel : String := String.intercalate "\n" [
  "// Generated from formal/Kernel.lean. Run formal/check.sh to verify.",
  "pub(super) fn project(left: i128, right: i128, net: i128) -> (i128, i128) {",
  "    (" ++ afterLeft.rust ++ ", " ++ afterRight.rust ++ ")",
  "}", "",
  "pub(super) fn gain(left: i128, right: i128, net: i128) -> i128 {",
  "    " ++ improvement.rust, "}"]

end Relay

def main : IO Unit := IO.println Relay.rustKernel
