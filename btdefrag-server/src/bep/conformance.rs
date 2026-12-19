//! Compare implementation observations to the independent BEP model.
//! Only the opt-in conformance tests need the Spock development tool.
use std::io::Write;
use std::path::Path;
use std::process::Command;

use serde_json::Value;

pub(super) fn trace(bep: u16, observations: impl IntoIterator<Item = Value>) {
    trace_model(&format!("bep_{bep:04}"), bep, observations);
}

pub(crate) fn trace_model(model: &str, bep: u16, observations: impl IntoIterator<Item = Value>) {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../spec");
    let dedicated = directory.join(format!("{model}.spock"));
    let spec = if dedicated.is_file() {
        dedicated
    } else {
        directory.join(format!("bep_{bep:04}.spock"))
    };
    let mut run = tempfile::Builder::new()
        .suffix(".jsonl")
        .tempfile()
        .unwrap();
    let mut count = 0;
    for observation in observations {
        assert!(
            observation["state"]
                .as_object()
                .is_some_and(|s| !s.is_empty()),
            "{model} needs observable state at every step"
        );
        if count > 0 {
            assert!(
                observation["action"].is_string(),
                "{model} needs named transitions"
            );
        }
        writeln!(run, "{observation}").unwrap();
        count += 1;
    }
    assert!(count > 1, "{model} needs a transition after initialization");
    run.flush().unwrap();
    let result = Command::new("spock")
        .arg("trace")
        .arg(spec)
        .arg(run.path())
        .arg("--model")
        .arg(model)
        .output()
        .expect("run the conformance suite inside nix develop");
    assert!(
        result.status.success(),
        "{model} diverged\n{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}
