use raft_core::{
    all_presets, preset_spec, run_simulation, EventAction, NodeId, Role, ENGINE_VERSION,
};
use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("crates/raft-core must sit two levels below repository root")
        .to_path_buf()
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|e| e.path())).collect();
    paths.sort();
    for path in paths {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if matches!(
            name,
            ".git" | ".toolchain" | "target" | "dist" | "node_modules"
        ) {
            continue;
        }
        if path.is_dir() {
            collect_files(&path, out);
        } else if path.is_file() {
            out.push(path);
        }
    }
}

fn is_severity_code(token: &str) -> bool {
    let bytes = token.as_bytes();
    if bytes.len() < 2 {
        return false;
    }
    matches!(bytes[0], b'C' | b'H' | b'M' | b'L') && bytes[1..].iter().all(|b| b.is_ascii_digit())
}

/// Detects parenthesized severity-number review tags or numbered regression markers.
fn line_has_review_tag(line: &str) -> bool {
    let bytes = line.as_bytes();
    // 1. Check parenthesized comma-separated codes, e.g. "(<tag>)" or "(<tag>, <tag>)".
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'(' {
            if let Some(rel_end) = line[i + 1..].find(')') {
                let inner = &line[i + 1..i + 1 + rel_end];
                if !inner.is_empty() && inner.split(',').all(|part| is_severity_code(part.trim())) {
                    return true;
                }
            }
        }
        i += 1;
    }

    // 2. Check "<code_token> regression" or "regression for <code_token>".
    let tokens: Vec<&str> = line
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .collect();
    for win in tokens.windows(2) {
        if is_severity_code(win[0]) && win[1].eq_ignore_ascii_case("regression") {
            return true;
        }
    }
    for win in tokens.windows(3) {
        if win[0].eq_ignore_ascii_case("regression")
            && win[1].eq_ignore_ascii_case("for")
            && is_severity_code(win[2])
        {
            return true;
        }
    }
    false
}

fn has_four_part_dotted_digits(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            let start = i;
            let mut parts = 0usize;
            let mut ok = true;
            loop {
                let seg_start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if i == seg_start {
                    ok = false;
                    break;
                }
                parts += 1;
                if i < bytes.len() && bytes[i] == b'.' {
                    i += 1;
                } else {
                    break;
                }
            }
            if ok && parts >= 4 {
                let before_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
                let after_ok = i == bytes.len() || !bytes[i].is_ascii_alphanumeric();
                if before_ok && after_ok {
                    return true;
                }
            }
        } else {
            i += 1;
        }
    }
    false
}

#[test]
fn asymmetric_triangle_roles_match_simulation_preset_and_readme() {
    let spec = preset_spec("asymmetric-triangle-liveness")
        .expect("asymmetric-triangle-liveness preset must exist");

    // Verify bidirectional A <-> C cut scheduled at tick 32.
    let has_a_to_c_cut = spec.events.iter().any(|ev| {
        ev.at_tick == 32
            && matches!(
                ev.action,
                EventAction::SetLink {
                    from: NodeId(0),
                    to: NodeId(2),
                    up: false,
                    ..
                }
            )
    });
    let has_c_to_a_cut = spec.events.iter().any(|ev| {
        ev.at_tick == 32
            && matches!(
                ev.action,
                EventAction::SetLink {
                    from: NodeId(2),
                    to: NodeId(0),
                    up: false,
                    ..
                }
            )
    });
    assert!(
        has_a_to_c_cut && has_c_to_a_cut,
        "A<->C must be cut at tick 32"
    );

    let sim = run_simulation(&spec).expect("asymmetric triangle sim must succeed");
    assert!(sim.safety.all_passed());
    assert_eq!(sim.metrics.leader_disruptions, 0);
    assert_eq!(sim.metrics.max_term, 6);
    assert_eq!(sim.metrics.spurious_term_bumps, 5);

    // Post-cut, C (NodeId(2)) remains the sole leader while A (NodeId(0)) inflates locally to T6.
    for tick in sim.tick_details.iter().filter(|d| d.tick > 32) {
        let leaders: Vec<NodeId> = tick
            .nodes
            .iter()
            .filter(|n| n.role == Role::Leader)
            .map(|n| n.id)
            .collect();
        assert_eq!(
            leaders,
            vec![NodeId(2)],
            "expected sole leader C (NodeId(2)) at tick {}, got {:?}",
            tick.tick,
            leaders
        );
    }
    let last = sim.tick_details.last().expect("final tick detail");
    assert_eq!(last.nodes[0].current_term, 6, "isolated A must reach T6");
    assert_eq!(last.nodes[1].current_term, 1, "bridge B must stay at T1");
    assert_eq!(last.nodes[2].current_term, 1, "leader C must stay at T1");

    // Enabling PreVote removes A's local term inflation.
    let mut pv_spec = spec;
    pv_spec.flags.pre_vote = true;
    let pv_sim = run_simulation(&pv_spec).expect("prevote triangle sim must succeed");
    assert_eq!(pv_sim.metrics.max_term, 1);
    assert_eq!(pv_sim.metrics.spurious_term_bumps, 0);
    assert_eq!(pv_sim.metrics.leader_disruptions, 0);

    // Preset metadata parity.
    let meta = all_presets()
        .into_iter()
        .find(|p| p.id == "asymmetric-triangle-liveness")
        .expect("preset metadata must exist");
    assert!(
        meta.label.contains("A↔B↔C") && meta.label.contains("A↮C"),
        "preset 02 label must show bidirectional A↔B↔C and A↮C cut, got: {}",
        meta.label
    );
    assert!(
        meta.summary.contains("leader C") && meta.summary.contains("isolated A"),
        "preset 02 summary must name leader C and isolated A, got: {}",
        meta.summary
    );
    assert!(
        !meta.summary.contains("leader A") && !meta.summary.contains("C still inflates"),
        "preset 02 summary must not invert A and C roles: {}",
        meta.summary
    );

    // README parity.
    let readme = fs::read_to_string(repo_root().join("README.md")).expect("read README.md");
    let triangle_bullet = readme
        .lines()
        .find(|l| l.contains("Asymmetric Triangle"))
        .expect("README must include Asymmetric Triangle bullet");
    assert!(
        triangle_bullet.contains("leader `C`")
            && triangle_bullet.contains("bridge follower `B`")
            && triangle_bullet.contains("`A`"),
        "README Asymmetric Triangle bullet must describe leader C, bridge follower B, and isolated A: {}",
        triangle_bullet
    );
    assert!(
        !triangle_bullet.contains("leader A") && !triangle_bullet.contains("isolated C"),
        "README Asymmetric Triangle bullet must not invert A and C roles: {}",
        triangle_bullet
    );

    let triangle_row = readme
        .lines()
        .find(|l| l.contains("asymmetric-triangle-liveness"))
        .expect("README must include asymmetric-triangle-liveness table row");
    assert!(
        triangle_row.contains("`A` inflates to `T6`") && triangle_row.contains("`A ↔ C` cut"),
        "README preset 02 table row must state A ↔ C cut and A inflates to T6: {}",
        triangle_row
    );
    assert!(
        !triangle_row.contains("`C` inflates to `T6`"),
        "README preset 02 table row must not state C inflates to T6: {}",
        triangle_row
    );
}

#[test]
fn public_sources_have_no_review_id_tags_or_library_panics() {
    let root = repo_root();
    let mut scan_files = Vec::new();
    for rel in ["crates", "tools", "scripts", "web/src"] {
        collect_files(&root.join(rel), &mut scan_files);
    }
    scan_files.push(root.join("README.md"));

    let mut tag_hits = Vec::new();
    for path in &scan_files {
        let Ok(content) = fs::read_to_string(path) else {
            continue;
        };
        let rel = path.strip_prefix(&root).unwrap_or(path);
        for (idx, line) in content.lines().enumerate() {
            if line_has_review_tag(line) {
                tag_hits.push(format!("{}:{}: {}", rel.display(), idx + 1, line.trim()));
            }
        }
    }
    assert!(
        tag_hits.is_empty(),
        "unexpected internal review-tag comments found:\n{}",
        tag_hits.join("\n")
    );

    // Non-bin library and WASM source files must not call panic/unwrap/expect macros.
    let forbidden_macros = [
        ".unwrap()",
        ".expect(",
        "panic!(",
        "todo!(",
        "unimplemented!(",
        "unreachable!(",
    ];
    let mut panic_hits = Vec::new();
    for src_dir in ["crates/raft-core/src", "crates/raft-wasm/src"] {
        let mut rs_files = Vec::new();
        collect_files(&root.join(src_dir), &mut rs_files);
        for path in rs_files {
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let rel = path.strip_prefix(&root).unwrap_or(&path);
            if rel.starts_with("crates/raft-core/src/bin") {
                continue;
            }
            let content = fs::read_to_string(&path).expect("read rust source");
            for (idx, line) in content.lines().enumerate() {
                for pat in forbidden_macros {
                    if line.contains(pat) {
                        panic_hits.push(format!(
                            "{}:{}: forbidden `{}`: {}",
                            rel.display(),
                            idx + 1,
                            pat,
                            line.trim()
                        ));
                    }
                }
            }
        }
    }
    assert!(
        panic_hits.is_empty(),
        "forbidden panic/unwrap calls in library/WASM src:\n{}",
        panic_hits.join("\n")
    );
}

#[test]
fn public_attribution_notices_and_harness_hygiene_hold() {
    let root = repo_root();

    // Positive public handle attribution across LICENSE, UI footer, plate generator, and SVGs.
    let license = fs::read_to_string(root.join("LICENSE")).expect("read LICENSE");
    assert!(
        license.contains("Copyright (c) 2026 pb-commits-it"),
        "LICENSE must carry pb-commits-it copyright"
    );

    let index_html = fs::read_to_string(root.join("web/index.html")).expect("read web/index.html");
    assert!(
        index_html.contains(
            "raft-partition-stage · DWG RP-01 · Deterministic Ongaro Raft + Porcupine Checker · pb-commits-it</span>"
        ),
        "web/index.html footer must carry public handle pb-commits-it"
    );

    let gen_plates = fs::read_to_string(root.join("tools/generate_plates.mjs"))
        .expect("read tools/generate_plates.mjs");
    assert!(
        gen_plates.contains("SCALE 1:1 · RUST/WASM · PB-COMMITS-IT"),
        "generate_plates.mjs title block must carry PB-COMMITS-IT"
    );
    assert!(
        gen_plates.contains("X86_64 LINUX"),
        "generate_plates.mjs benchmark header must use generic X86_64 LINUX wording"
    );

    for svg_rel in [
        "assets/architecture-light.svg",
        "assets/architecture-dark.svg",
    ] {
        let svg = fs::read_to_string(root.join(svg_rel)).expect("read architecture SVG");
        assert!(
            svg.contains("SCALE 1:1 · RUST/WASM · PB-COMMITS-IT"),
            "{svg_rel} title block must carry PB-COMMITS-IT"
        );
        assert!(
            svg.contains("<metadata id=\"font-license\">") && svg.contains("SIL OPEN FONT LICENSE"),
            "{svg_rel} must embed XML-safe SIL OFL 1.1 <metadata id=\"font-license\">"
        );
        assert!(
            svg.contains("X86_64 LINUX"),
            "{svg_rel} benchmark header must use generic X86_64 LINUX wording"
        );
    }

    // Third-party notices and README link.
    let notices = fs::read_to_string(root.join("THIRD_PARTY_NOTICES.md"))
        .expect("THIRD_PARTY_NOTICES.md must exist at repository root");
    for required in [
        "Instrument Serif",
        "Inter Tight",
        "IBM Plex Mono",
        "Reserved Font Name",
        "SIL OPEN FONT LICENSE",
        "axe-core",
        "esbuild",
        "typescript",
    ] {
        assert!(
            notices.contains(required),
            "THIRD_PARTY_NOTICES.md missing required section/token: {required}"
        );
    }
    assert!(
        !has_four_part_dotted_digits(&notices),
        "THIRD_PARTY_NOTICES.md must not contain 4-part dotted version strings"
    );

    let readme = fs::read_to_string(root.join("README.md")).expect("read README.md");
    assert!(
        readme.contains("THIRD_PARTY_NOTICES.md"),
        "README.md must link THIRD_PARTY_NOTICES.md"
    );
    assert!(
        readme.contains("x86_64 Linux"),
        "README.md benchmark note must use generic x86_64 Linux host wording"
    );

    // Headless Chrome + CARGO_TARGET_DIR harness contracts.
    let cdp_helper =
        fs::read_to_string(root.join("tools/cdp_helper.mjs")).expect("read tools/cdp_helper.mjs");
    for flag in [
        "--password-store=basic",
        "--no-first-run",
        "--no-default-browser-check",
    ] {
        assert!(
            cdp_helper.contains(flag),
            "tools/cdp_helper.mjs must pass {flag} to Chrome"
        );
    }

    let build_wasm =
        fs::read_to_string(root.join("scripts/build_wasm.sh")).expect("read scripts/build_wasm.sh");
    assert!(
        build_wasm.contains("CARGO_TARGET_DIR"),
        "scripts/build_wasm.sh must honor CARGO_TARGET_DIR"
    );

    let headless_test = fs::read_to_string(root.join("tools/test_wasm_headless.mjs"))
        .expect("read tools/test_wasm_headless.mjs");
    assert!(
        headless_test.contains("CARGO_TARGET_DIR"),
        "tools/test_wasm_headless.mjs must honor CARGO_TARGET_DIR"
    );

    // Structural version parity across ENGINE_VERSION, Cargo.toml, and web/package.json.
    let cargo_toml = fs::read_to_string(root.join("Cargo.toml")).expect("read Cargo.toml");
    assert!(
        cargo_toml.contains(&format!("version = \"{ENGINE_VERSION}\"")),
        "Cargo.toml workspace version must match ENGINE_VERSION ({ENGINE_VERSION})"
    );
    let web_pkg = fs::read_to_string(root.join("web/package.json")).expect("read web/package.json");
    assert!(
        web_pkg.contains(&format!("\"version\": \"{ENGINE_VERSION}\"")),
        "web/package.json version must match ENGINE_VERSION ({ENGINE_VERSION})"
    );

    // Headless replay CLI source presence and zero .github directory.
    assert!(
        root.join("crates/raft-core/src/bin/raft_replay.rs")
            .is_file(),
        "crates/raft-core/src/bin/raft_replay.rs must exist"
    );
    assert!(
        !root.join(".github").exists(),
        ".github directory must not exist on this repository"
    );

    // Opt-in top-level repository cleanliness check when STRICT_CLEAN_TREE=1 is set.
    if std::env::var("STRICT_CLEAN_TREE").ok().as_deref() == Some("1") {
        let allowed_top_level = [
            ".cargo",
            ".gitignore",
            ".gitleaks.toml",
            "Cargo.lock",
            "Cargo.toml",
            "LICENSE",
            "README.md",
            "THIRD_PARTY_NOTICES.md",
            "assets",
            "crates",
            "scripts",
            "tools",
            "web",
        ];
        let mut unexpected = Vec::new();
        for entry in fs::read_dir(&root).expect("read repo root").flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if matches!(
                name.as_str(),
                ".git" | ".toolchain" | "target" | "dist" | "node_modules"
            ) {
                continue;
            }
            if !allowed_top_level.contains(&name.as_str()) {
                unexpected.push(name);
            }
        }
        assert!(
            unexpected.is_empty(),
            "STRICT_CLEAN_TREE=1 found unexpected top-level entries: {:?}",
            unexpected
        );
    }
}
