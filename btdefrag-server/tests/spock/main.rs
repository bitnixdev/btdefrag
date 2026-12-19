//! Cargo builds this driver in the same profile as the tests. Spock chooses
//! the actions and checks each observed result against the corresponding model.
mod dht_sample;
mod distribution;
mod peer_wire;
mod priority;
mod reassign;
mod selection;
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    env,
    io::{self, BufRead, Write},
    path::Path,
    process::Command,
};

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    if args.next().as_deref() == Some("--drive") {
        let name = args.next().context("missing driver name")?;
        return tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(drive(&name));
    }
    let requested = env::args().skip(1).collect::<Vec<_>>();
    if !requested
        .iter()
        .any(|arg| matches!(arg.as_str(), "--include-ignored" | "--ignored"))
    {
        return Ok(());
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut cmd = Command::new("spock");
    cmd.current_dir(root)
        .args(["test", "spec", "--entry-bin"])
        .arg(format!("btdefrag-spock={}", env::current_exe()?.display()));
    if let Some(directory) = env::var_os("BTDEFRAG_SPOCK_REPORTS") {
        let report = cmd.arg("--json").output()?;
        anyhow::ensure!(
            report.status.success(),
            "Spock driver failed\n{}\n{}",
            String::from_utf8_lossy(&report.stdout),
            String::from_utf8_lossy(&report.stderr)
        );
        std::fs::write(Path::new(&directory).join("drivers"), report.stdout)?;
    } else {
        assert!(cmd.status()?.success(), "Spock model-driven tests failed");
    }
    Ok(())
}

async fn drive(name: &str) -> Result<()> {
    let mut catalog: Option<selection::Catalog> = None;
    let mut distribution = None;
    let mut sampler = None;
    let mut out = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let msg: Value = serde_json::from_str(&line?)?;
        if msg["op"] == "quit" {
            break;
        }
        let observation = match name {
            "magnet_selection" => {
                if msg["op"] == "reset" {
                    if let Some(current) = catalog.take() {
                        current.finish().await?;
                    }
                    catalog = Some(selection::Catalog::open().await?);
                }
                catalog
                    .as_mut()
                    .context("expected catalog reset")?
                    .observe(&msg)
                    .await?
            }
            "super_seed" => {
                if msg["op"] == "reset" {
                    distribution = Some(distribution::Distribution::open()?);
                }
                distribution
                    .as_mut()
                    .context("expected distribution reset")?
                    .observe(&msg)?
            }
            "reassign" => reassign::observe(&msg).await?,
            "priority" => priority::observe(&msg).await?,
            "dht_sample" => {
                if msg["op"] == "reset" {
                    sampler = Some(dht_sample::Probe::open().await?);
                }
                sampler
                    .as_mut()
                    .context("expected DHT reset")?
                    .observe(&msg)
                    .await?
            }
            "peer_wire" => peer_wire::observe(&msg).await?,
            _ => anyhow::bail!("unknown test {name}"),
        };
        writeln!(out, "{}", json!({"state":observation}))?;
        out.flush()?;
    }
    if let Some(current) = catalog {
        current.finish().await?;
    }
    Ok(())
}
