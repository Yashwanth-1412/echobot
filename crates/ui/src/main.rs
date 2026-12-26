//! Desktop entry point for `echobot`.
//!
//! Supports `--playground [approval|file-approval|harness|streaming|empty]`
//! (or `ECHOBOT_PLAYGROUND=<scenario>`) to launch the fixture-backed Design
//! Playground without live credentials or network access.

use gpui_kit::component::ThemeMode;
use gpui_kit::{AppContext as _, Bounds, TaskExt as _, WindowBounds, WindowOptions, px, size};
use ui::{
    PlaygroundScenario, UiBridge, WorkspaceInitialSelection, WorkspaceView, bind_workspace_keys,
    build_playground_seed, init_harbor_theme,
};

fn requested_playground_scenario() -> Option<PlaygroundScenario> {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--playground" {
            let next = args.next();
            return Some(
                next.as_deref()
                    .map_or(PlaygroundScenario::Approval, PlaygroundScenario::parse),
            );
        }
        if let Some(value) = arg.strip_prefix("--playground=") {
            return Some(PlaygroundScenario::parse(value));
        }
    }
    std::env::var("ECHOBOT_PLAYGROUND")
        .ok()
        .filter(|value| !value.trim().is_empty() && value.trim() != "0")
        .map(|value| PlaygroundScenario::parse(&value))
}

fn main() {
    let playground = requested_playground_scenario();
    let (bridge, initial) = match playground {
        Some(scenario) => match build_playground_seed(scenario) {
            Ok(seed) => {
                let (bridge, agent_id, thread_id, _) = seed.into_parts();
                (
                    bridge,
                    WorkspaceInitialSelection::new()
                        .with_agent(agent_id)
                        .with_thread(thread_id),
                )
            }
            Err(error) => {
                eprintln!("echobot playground failed to start: {error}");
                return;
            }
        },
        None => match UiBridge::open_default_live() {
            Ok(bridge) => (bridge, WorkspaceInitialSelection::new()),
            Err(error) => {
                eprintln!("echobot failed to start: {error}");
                return;
            }
        },
    };

    gpui_kit::application()
        .with_assets(gpui_kit::assets::Assets)
        .run(move |cx| {
            gpui_kit::init(cx);
            init_harbor_theme(cx, ThemeMode::Dark);
            bind_workspace_keys(cx);

            let options = WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(Bounds::new(
                    Default::default(),
                    size(px(1280.), px(820.)),
                ))),
                ..Default::default()
            };
            let bridge_for_window = bridge.clone();
            let initial_for_window = initial.clone();
            gpui_kit::open_window(options, cx, move |window, cx| {
                cx.new(|cx| WorkspaceView::new(bridge_for_window, initial_for_window, window, cx))
            })
            .detach_and_log_err(cx);
        });
}
