import Lean

open Lean

-- Inspect declarations by their defining module, including private and
-- generated theorems. This is independent of the source declaration scan.
run_cmd do
  let env ← getEnv
  let mut count : Nat := 0
  for mod in env.header.moduleNames, data in env.header.moduleData do
    if (`ZeroCDC).isPrefixOf mod || (`LoglessReplication).isPrefixOf mod then
      let mut checked : Nat := 0
      for name in data.constNames do
        let some info := env.find? name | throwError "missing {name}"
        if info.isAxiom then throwError "unexpected axiom {name}"
        if info.isTheorem then
          for ax in ← collectAxioms name do
            unless #[`propext, `Classical.choice, `Quot.sound].contains ax do
              throwError "theorem {name} depends on {ax}"
          checked := checked + 1
      logInfo m!"{mod}: {checked} theorem declarations"
      count := count + checked
  if count == 0 then throwError "no project theorems found"
  logInfo m!"Axiom dependencies checked for {count} theorem declarations including generated helpers"
