use std::process::Command;

#[cfg(target_os = "linux")]
#[test]
fn runtime_retirement_preserves_authority_replay_and_consumers() {
    for script in ["tests/runtime_data.py", "tests/runtime_maintenance.py", "tests/runtime_data_bootstrap.py", "tests/data_lifecycle.py", "tests/storage_cleanup.py", "tests/job_retirement_queue.py", "tests/flow_job_retirement.py"] {
        assert!(Command::new("python3").args(["-B", script]).status()
            .expect("Python is required for runtime retirement checks").success(), "{script} failed");
    }
    for script in ["tests/bounded_status.py", "tests/runtime_validation.py", "tests/job_retirement.py"] {
        assert!(Command::new("python3").args(["-B", script, env!("CARGO_BIN_EXE_ascin")]).status()
            .expect("Python is required for live Core retirement checks").success(), "{script} failed");
    }
}

// Exercise the actual coordination binary and public HTTP contract from Cargo's check chain.
#[test]
fn maintenance_jobs_build_their_original_commits() {
    let python = if cfg!(windows) { "python" } else { "python3" };
    let status = Command::new(python)
        .args(["tests/git_pin.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("Python is required for the external coordination client test");
    assert!(status.success(), "Git source pin integration test failed");
}

#[test]
fn maintainer_provisions_and_returns_a_candidate() {
    let python = if cfg!(windows) { "python" } else { "python3" };
    let status = Command::new(python)
        .args(["-B", "tests/provisioning.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("Python is required for the provisioning test");
    assert!(
        status.success(),
        "agent provisioning integration test failed"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn managed_job_open_preserves_ordered_hints_and_original_pins() {
    let status = Command::new("python3")
        .args(["-B", "tests/managed_job_open.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("Python is required for the managed job-open test");
    assert!(status.success(), "managed job-open integration test failed");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn published_release_records_exact_binary_validation() {
    let status = Command::new("python3")
        .args([
            "-B",
            "tests/release_manifest.py",
            env!("CARGO_BIN_EXE_ascin"),
        ])
        .status()
        .expect("Python is required for the release manifest test");
    assert!(status.success(), "release manifest integration test failed");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn host_launcher_recovers_both_selection_boundaries() {
    let status = Command::new("python3")
        .args(["-B", "tests/host_takeover.py", env!("CARGO_BIN_EXE_ascin")])
        .env_remove("ASCIN_LAUNCHER_DIGEST")
        .status()
        .expect("Python is required for the Linux host launcher test");
    assert!(status.success(), "host launcher integration test failed");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn tool_rollout_keeps_existing_implementation_pins() {
    let status = Command::new("python3")
        .args(["-B", "tests/tool_revisions.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("Python is required for the tool revision test");
    assert!(status.success(), "tool revision integration test failed");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn tool_set_rollout_preserves_dependency_pins() {
    let status = Command::new("python3")
        .args(["-B", "tests/tool_sets.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("Python is required for the tool-set rollout test");
    assert!(status.success(), "tool-set rollout integration test failed");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn launcher_upgrade_recovers_last_confirmed_package() {
    let status = Command::new("python3")
        .args([
            "-B",
            "tests/launcher_upgrade.py",
            env!("CARGO_BIN_EXE_ascin"),
        ])
        .env_remove("ASCIN_LAUNCHER_DIGEST")
        .status()
        .expect("Python is required for the launcher upgrade regression");
    assert!(status.success(), "launcher upgrade integration test failed");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn enrolled_linux_host_participants_extend_the_registered_toolset() {
    let status = Command::new("python3")
        .args(["-B", "tests/capability.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("capability acceptance runtime");
    assert!(status.success());
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn monitor_and_peer_hubs_reconcile() {
    assert!(Command::new("python3")
        .args(["-B", "tests/command_bridge.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("monitor runtime")
        .success());
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn disconnected_sessions_resume_or_hand_off_once() {
    assert!(Command::new("python3")
        .args(["-B", "tests/session_waits.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("session wait runtime")
        .success());
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn enrolled_linux_host_validates_composed_tools() {
    assert!(Command::new("python3")
        .args(["-B", "tests/compositions.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("composition runtime")
        .success());
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn reviewed_batch_programs_reach_the_installed_acceptance_gate() {
    let binary = env!("CARGO_BIN_EXE_ascin");
    for script in [
        "tests/project_utilities.py",
        "tests/enrollment_reconcile.py",
        "tests/baseline_custody.py",
        "tests/disposable_program_scope.py",
        "tests/inbox_readiness.py",
        "tests/utility_enrollment_integration.py",
        "tests/utility_dependencies.py",
        "tests/disposable_tools.py",
        "tests/utility_repair.py",
        "tests/disposable_diagnostics.py",
        "tests/utility_failure.py",
        "tests/provision_reexec.py",
        "tests/nested_fixture_launch.py",
        "tests/queued_route_flow.py",
        "tests/route_handoff_custody.py",
        "tests/case_facts.py",
        "tests/composition_repair.py",
        "tests/batch_case_transport.py",
        "tests/batch_discard.py",
        "tests/owner_test_scope.py",
    ] {
        let status = Command::new("python3")
            .args(["-B", script, binary])
            .status()
            .expect("Python is required for the batch acceptance regressions");
        assert!(status.success(), "{script} failed");
    }
    for script in [
        "tests/installed_checks.py",
        "tests/production_batch_flow.py",
        "tests/utility_return.py",
        "tests/disposable_logs.py",
        "tests/source_test_budget.py",
        "tests/evidence_verification_helper.py",
        "tests/fixture_policy_readiness.py",
        "tests/production_observations.py",
        "tests/route_override_handoffs.py",
        "tests/route_overrides.py",
        "tests/validated_scope_routing.py",
        "tests/regression_replacement.py",
        "tests/regression_replacement_migration.py",
        "tests/owner_queue_recovery.py",
        "tests/notice_delivery.py",
        "tests/compact_context.py",
        "tests/case_record_migration.py",
        "tests/flow_provider_denial.py",
    ] {
        let status = Command::new("python3")
            .args(["-B", script])
            .status()
            .expect("Python is required for the acceptance policy regressions");
        assert!(status.success(), "{script} failed");
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn enrolled_linux_host_flow_rehearses_a_feature() {
    assert!(Command::new("python3")
        .args(["-B", "tests/native_batch.py", env!("CARGO_BIN_EXE_ascin")])
        .status()
        .expect("native batch handoff fixture")
        .success());
    assert!(Command::new("python3")
        .args(["-B", "tests/source_disposition.py"])
        .status()
        .expect("source disposition and resolution fixture")
        .success());
    assert!(Command::new("python3")
        .args(["-B", "tests/role_thread_adapter.py"])
        .status()
        .expect("role thread adapter fixture")
        .success());
    assert!(Command::new("python3")
        .args(["-B", "tests/flow.py", env!("CARGO_BIN_EXE_ascin")])
        .env("ASCIN_TEST_CASE_RECORDS", "1")
        .status()
        .expect("Flow rehearsal runtime")
        .success());
    assert!(Command::new("python3")
        .args(["-B", "tests/flow.py", env!("CARGO_BIN_EXE_ascin"), "--repair-transport"])
        .status()
        .expect("managed composition repair transport")
        .success());
}
