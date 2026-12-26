//! Offscreen WGPU / Metal screenshot runner driving the fixture-backed Design
//! Playground through `gpui_kit::driver::Session`.
//!
//! Run with:
//! `cargo run -p ui --example screenshot_playground --features driver -- /tmp/echobot-ui-shots`

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::path::PathBuf;
    use std::sync::Arc;

    use gpui_kit::assets::Assets;
    use gpui_kit::component::ThemeMode;
    use gpui_kit::driver::Session;
    use gpui_kit::{
        AppContext as _, Bounds, HeadlessAppContext, WindowBounds, WindowOptions, px, size,
    };
    use ui::{
        PlaygroundScenario, WorkspaceInitialSelection, WorkspaceView, bind_workspace_keys,
        build_playground_seed, init_harbor_theme,
    };

    let out_dir = std::env::args()
        .nth(1)
        .map_or_else(|| PathBuf::from("/tmp/echobot-ui-shots"), PathBuf::from);
    std::fs::create_dir_all(&out_dir)?;

    let seed = build_playground_seed(PlaygroundScenario::Approval)?;
    let (bridge, initial_agent, initial_thread, _) = seed.into_parts();
    let initial = WorkspaceInitialSelection::new()
        .with_agent(initial_agent)
        .with_thread(initial_thread);

    let mut cx = HeadlessAppContext::with_platform(
        gpui_kit::platform::current_platform(true).text_system(),
        Arc::new(Assets),
        gpui_kit::platform::current_headless_renderer,
    );
    cx.update(|cx| {
        gpui_kit::init(cx);
        init_harbor_theme(cx, ThemeMode::Dark);
        bind_workspace_keys(cx);
    });

    let opening = cx.update(|cx| {
        gpui_kit::open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(Bounds::new(
                    Default::default(),
                    size(px(1280.), px(820.)),
                ))),
                focus: false,
                show: false,
                ..Default::default()
            },
            cx,
            move |window, cx| cx.new(|cx| WorkspaceView::new(bridge, initial, window, cx)),
        )
    });
    cx.run_until_parked();
    let Some(handle) = cx.update(|cx| cx.windows().last().copied()) else {
        return Err("headless playground window failed to open".into());
    };
    drop(opening);

    let mut session = Session::new();
    session.add_window(handle);

    let shot = |name: &str| out_dir.join(name).display().to_string();
    enum Step {
        Cmd(String),
        SettleMs(u64),
    }
    let steps = [
        Step::Cmd("appearance dark".to_owned()),
        Step::Cmd(format!("screenshot {}", shot("01-approval-dark.png"))),
        Step::Cmd("appearance light".to_owned()),
        Step::Cmd(format!("screenshot {}", shot("02-approval-light.png"))),
        Step::Cmd("appearance dark".to_owned()),
        Step::Cmd("click id:sidebar-providers-btn".to_owned()),
        Step::SettleMs(400),
        Step::Cmd(format!("screenshot {}", shot("03-providers-dark.png"))),
        Step::Cmd("appearance light".to_owned()),
        Step::SettleMs(120),
        Step::Cmd(format!("screenshot {}", shot("04-providers-light.png"))),
        Step::Cmd("key escape".to_owned()),
        Step::SettleMs(350),
        Step::Cmd("appearance dark".to_owned()),
        Step::Cmd("click id:header-audit-btn".to_owned()),
        Step::SettleMs(400),
        Step::Cmd(format!("screenshot {}", shot("05-audit-dark.png"))),
        Step::Cmd("key escape".to_owned()),
        Step::SettleMs(350),
        Step::Cmd("click label:\"File-scope edit approval\"".to_owned()),
        Step::Cmd(format!("screenshot {}", shot("06-file-approval-dark.png"))),
        Step::Cmd("click id:approval-once-call-edit-features".to_owned()),
        Step::SettleMs(120),
        Step::Cmd(format!(
            "screenshot {}",
            shot("06b-approval-receipt-dark.png")
        )),
        Step::Cmd("click label:\"Codex Harness\"".to_owned()),
        Step::Cmd("click label:\"Expand exec git status --short\"".to_owned()),
        Step::SettleMs(120),
        Step::Cmd(format!(
            "screenshot {}",
            shot("08-harness-expanded-dark.png")
        )),
    ];

    for step in &steps {
        match step {
            Step::SettleMs(ms) => {
                let ticks = (*ms / 16).max(2);
                for _ in 0..ticks {
                    std::thread::sleep(std::time::Duration::from_millis(16));
                    cx.background_executor()
                        .advance_clock(std::time::Duration::from_millis(16));
                    cx.run_until_parked();
                    let _ = cx.update(|cx| session.execute("frame 1", cx));
                }
            }
            Step::Cmd(line) => {
                cx.run_until_parked();
                let reply = cx
                    .update(|cx| session.execute(line, cx))
                    .ok_or_else(|| format!("empty driver reply for `{line}`"))?;
                let parsed: serde_json::Value = serde_json::from_str(&reply)?;
                if parsed["ok"] != true {
                    return Err(format!("driver command `{line}` failed: {reply}").into());
                }
                println!("{line} -> {reply}");
            }
        }
    }

    Ok(())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn main() {
    println!("screenshot_playground: skipped on platforms without GPUI headless renderer");
}
