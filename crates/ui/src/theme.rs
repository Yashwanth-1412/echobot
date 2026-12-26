//! Harbor Light and Harbor Dark theme definitions for `echobot`.
//!
//! Application UI modules never embed raw hex, RGB, or HSLA values; all colors
//! resolve through `cx.theme()` semantic tokens populated from this theme set.

use gpui_kit::App;
use gpui_kit::component::{Theme, ThemeMode, ThemeRegistry};

/// Theme name registered for Harbor Dark.
pub const HARBOR_DARK_NAME: &str = "Harbor Dark";
/// Theme name registered for Harbor Light.
pub const HARBOR_LIGHT_NAME: &str = "Harbor Light";

const HARBOR_THEMES_JSON: &str = r##"{
  "name": "Harbor",
  "author": "echobot",
  "themes": [
    {
      "is_default": true,
      "name": "Harbor Light",
      "mode": "light",
      "font.size": 14.0,
      "mono_font.size": 12.5,
      "radius": 8,
      "radius.lg": 12,
      "shadow": true,
      "colors": {
        "background": "#fbfbfc",
        "foreground": "#171a20",
        "border": "#dfe3ea",
        "input.border": "#d4dae4",
        "ring": "#2f6fed",
        "caret": "#171a20",
        "selection.background": "#2f6fed33",
        "overlay": "#0f111524",
        "window.border": "#dfe3ea",
        "sidebar.background": "#f3f5f8",
        "sidebar.foreground": "#171a20",
        "sidebar.border": "#dfe3ea",
        "sidebar.accent.background": "#e6eefb",
        "sidebar.accent.foreground": "#171a20",
        "sidebar.primary.background": "#2f6fed",
        "sidebar.primary.foreground": "#ffffff",
        "group_box.background": "#ffffff",
        "group_box.foreground": "#171a20",
        "popover.background": "#ffffff",
        "popover.foreground": "#171a20",
        "muted.background": "#f4f6fa",
        "muted.foreground": "#5d6675",
        "accent.background": "#eef2f8",
        "accent.foreground": "#171a20",
        "secondary.background": "#eef1f6",
        "secondary.foreground": "#171a20",
        "secondary.hover.background": "#e4e9f1",
        "secondary.active.background": "#dae1ec",
        "primary.background": "#2f6fed",
        "primary.foreground": "#ffffff",
        "primary.hover.background": "#245fd8",
        "primary.active.background": "#1e52bd",
        "success.background": "#2e7d5b",
        "success.foreground": "#ffffff",
        "warning.background": "#a56a12",
        "warning.foreground": "#ffffff",
        "danger.background": "#c04343",
        "danger.foreground": "#ffffff",
        "info.background": "#2563b8",
        "info.foreground": "#ffffff",
        "link": "#2f6fed",
        "link.hover": "#245fd8",
        "link.active": "#1e52bd",
        "list.background": "#ffffff",
        "list.active.background": "#e6eefb",
        "list.active.border": "#2f6fed",
        "list.hover.background": "#f1f4f9",
        "list.even.background": "#fafbfd",
        "list.head.background": "#f3f5f8",
        "list.head.foreground": "#5d6675",
        "list.highlight.foreground": "#2f6fed",
        "table.background": "#ffffff",
        "table.active.background": "#e6eefb",
        "table.active.border": "#2f6fed",
        "table.hover.background": "#f1f4f9",
        "table.even.background": "#fafbfd",
        "table.head.background": "#f3f5f8",
        "table.head.foreground": "#5d6675",
        "table.row.border": "#dfe3ea",
        "status_bar.background": "#f3f5f8",
        "status_bar.border": "#dfe3ea",
        "title_bar.background": "#f3f5f8",
        "title_bar.border": "#dfe3ea",
        "scrollbar.background": "#fbfbfc00",
        "scrollbar.thumb.background": "#8a93a280",
        "scrollbar.thumb.hover.background": "#5d6675b3",
        "switch.background": "#cfd6e2",
        "skeleton.background": "#eef1f6",
        "progress.bar.background": "#2f6fed",
        "drag.border": "#2f6fed",
        "drop_target.background": "#2f6fed2e"
      }
    },
    {
      "is_default": true,
      "name": "Harbor Dark",
      "mode": "dark",
      "font.size": 14.0,
      "mono_font.size": 12.5,
      "radius": 8,
      "radius.lg": 12,
      "shadow": true,
      "colors": {
        "background": "#0f1115",
        "foreground": "#e8ebf0",
        "border": "#2a303c",
        "input.border": "#2a303c",
        "ring": "#6ea8fe",
        "caret": "#e8ebf0",
        "selection.background": "#6ea8fe3d",
        "overlay": "#05070a70",
        "window.border": "#2a303c",
        "sidebar.background": "#14171d",
        "sidebar.foreground": "#e8ebf0",
        "sidebar.border": "#2a303c",
        "sidebar.accent.background": "#223047",
        "sidebar.accent.foreground": "#e8ebf0",
        "sidebar.primary.background": "#6ea8fe",
        "sidebar.primary.foreground": "#0b1220",
        "group_box.background": "#181c24",
        "group_box.foreground": "#e8ebf0",
        "popover.background": "#181c24",
        "popover.foreground": "#e8ebf0",
        "muted.background": "#151922",
        "muted.foreground": "#9aa3b2",
        "accent.background": "#1e232d",
        "accent.foreground": "#e8ebf0",
        "secondary.background": "#1e232d",
        "secondary.foreground": "#e8ebf0",
        "secondary.hover.background": "#262c38",
        "secondary.active.background": "#2b3240",
        "primary.background": "#6ea8fe",
        "primary.foreground": "#0b1220",
        "primary.hover.background": "#82b5ff",
        "primary.active.background": "#5b98f5",
        "success.background": "#7fb89a",
        "success.foreground": "#0b1812",
        "warning.background": "#e0b060",
        "warning.foreground": "#1c1405",
        "danger.background": "#e07a7a",
        "danger.foreground": "#1f0b0b",
        "info.background": "#7fb3e6",
        "info.foreground": "#0a1520",
        "link": "#6ea8fe",
        "link.hover": "#82b5ff",
        "link.active": "#5b98f5",
        "list.background": "#14171d",
        "list.active.background": "#223047",
        "list.active.border": "#6ea8fe",
        "list.hover.background": "#1e232d",
        "list.even.background": "#161a21",
        "list.head.background": "#14171d",
        "list.head.foreground": "#9aa3b2",
        "list.highlight.foreground": "#6ea8fe",
        "table.background": "#14171d",
        "table.active.background": "#223047",
        "table.active.border": "#6ea8fe",
        "table.hover.background": "#1e232d",
        "table.even.background": "#161a21",
        "table.head.background": "#14171d",
        "table.head.foreground": "#9aa3b2",
        "table.row.border": "#2a303c",
        "status_bar.background": "#14171d",
        "status_bar.border": "#2a303c",
        "title_bar.background": "#14171d",
        "title_bar.border": "#2a303c",
        "scrollbar.background": "#0f111500",
        "scrollbar.thumb.background": "#6c758580",
        "scrollbar.thumb.hover.background": "#9aa3b2b3",
        "switch.background": "#2a303c",
        "skeleton.background": "#1e232d",
        "progress.bar.background": "#6ea8fe",
        "drag.border": "#6ea8fe",
        "drop_target.background": "#6ea8fe33"
      }
    }
  ]
}"##;

/// Registers the Harbor Light and Harbor Dark theme definitions and activates
/// `initial_mode`.
pub fn init_harbor_theme(cx: &mut App, initial_mode: ThemeMode) {
    let loaded = ThemeRegistry::global_mut(cx).load_themes_from_str(HARBOR_THEMES_JSON);
    if loaded.is_ok() {
        let light = ThemeRegistry::global(cx)
            .themes()
            .get(HARBOR_LIGHT_NAME)
            .cloned();
        let dark = ThemeRegistry::global(cx)
            .themes()
            .get(HARBOR_DARK_NAME)
            .cloned();
        Theme::update(cx, |theme| {
            if let Some(config) = light {
                theme.light_theme = config;
            }
            if let Some(config) = dark {
                theme.dark_theme = config;
            }
        });
    }
    Theme::change(initial_mode, None, cx);
}
