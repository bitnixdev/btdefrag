(group_by(.model) | map({
  model: .[0].model,
  actions: .[0].coverage.leaf_actions,
  observed: [.[].coverage.actions[]] | unique
})) as $runs
| $drivers[0] as $tests
| ($models | map(.model)) as $names
| ($runs | map(.model)) as $replayed
# The branching-time property inherits the replayed lookup model.
| (if $replayed | index("bep_0005_lookup") then ["bep_0005_lookup_progress"] else [] end) as $progress
| ($names - $replayed - ($tests | map(.model)) - $progress) as $missing
| [
    ($runs[] | select(.actions - .observed != []) | {model, missing: (.actions - .observed)}),
    ($tests[] | select(.passed != true or .actions_covered != .actions_total) | {model, missing: .missing_actions})
  ] as $gaps
| if ($names | length) == 0 or ($tests | length) == 0 then error("Empty Spock suite")
  elif any($models[]; .outcome.kind != "ok" or .unchecked != []) then error("Unchecked Spock properties")
  elif $missing != [] or $gaps != [] then error("Unexercised models \($missing), actions \($gaps)")
  else "\($names|length) exact models, \($models|map(.distinct)|add) states, \($replayed|length) replayed models, \(length) traces, \($runs|map(.actions|length)|add) replay actions, \($tests|length) drivers"
  end
