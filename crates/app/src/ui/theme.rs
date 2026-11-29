use gpui_kit::component::{Theme, ThemeMode};
use gpui_kit::{App, Hsla, px, rgb};

#[inline]
pub fn hex(val: u32) -> Hsla {
    rgb(val).into()
}

pub fn apply_native_theme(dark: bool, cx: &mut App) {
    Theme::change(
        if dark {
            ThemeMode::Dark
        } else {
            ThemeMode::Light
        },
        None,
        cx,
    );

    Theme::update(cx, |theme| {
        theme.radius = px(6.0);
        theme.radius_lg = px(8.0);
        let c = &mut theme.colors;

        if dark {
            c.background = hex(0x16181D);
            c.foreground = hex(0xEEF0F4);
            c.muted = hex(0x252933);
            c.muted_foreground = hex(0x8F97A6);
            c.secondary = hex(0x1D2028);
            c.secondary_hover = hex(0x262A35);
            c.secondary_active = hex(0x191C23);
            c.secondary_foreground = hex(0xE4E7EC);
            c.border = hex(0x2A2E39);
            c.input = hex(0x363A43);
            c.popover = hex(0x1D2028);
            c.popover_foreground = hex(0xEEF0F4);
            c.accent = hex(0x262A35);
            c.accent_foreground = hex(0xEEF0F4);
            c.ring = hex(0x2B8CF6);

            c.sidebar = hex(0x121419);
            c.sidebar_foreground = hex(0xD8DCE3);
            c.sidebar_border = hex(0x2A2E39);
            c.sidebar_accent = hex(0x222630);
            c.sidebar_accent_foreground = hex(0xEEF0F4);
            c.sidebar_primary = hex(0x2B8CF6);
            c.sidebar_primary_foreground = hex(0xFFFFFF);

            c.primary = hex(0x2B8CF6);
            c.primary_hover = hex(0x429BF8);
            c.primary_active = hex(0x1C7AE0);
            c.primary_foreground = hex(0xFFFFFF);

            c.button_primary = hex(0x2B8CF6);
            c.button_primary_hover = hex(0x429BF8);
            c.button_primary_active = hex(0x1C7AE0);
            c.button_primary_foreground = hex(0xFFFFFF);

            c.button_secondary = hex(0x232732);
            c.button_secondary_hover = hex(0x2C313E);
            c.button_secondary_active = hex(0x1D2029);
            c.button_secondary_foreground = hex(0xE4E7EC);

            c.button = hex(0x232732);
            c.button_hover = hex(0x2C313E);
            c.button_active = hex(0x1D2029);
            c.button_foreground = hex(0xE4E7EC);

            c.list = hex(0x16181D);
            c.list_even = hex(0x191B22);
            c.list_hover = hex(0x222630);
            c.list_active = hex(0x1B2B40);
            c.list_active_border = hex(0x2B8CF6);
            c.list_head = hex(0x13151A);

            c.table = hex(0x16181D);
            c.table_even = hex(0x191B22);
            c.table_hover = hex(0x222630);
            c.table_active = hex(0x1B2B40);
            c.table_active_border = hex(0x2B8CF6);
            c.table_head = hex(0x13151A);
            c.table_head_foreground = hex(0x8F97A6);
            c.table_row_border = hex(0x232731);

            c.title_bar = hex(0x121419);
            c.title_bar_border = hex(0x2A2E39);
            c.status_bar = hex(0x121419);
            c.status_bar_border = hex(0x2A2E39);

            c.switch = hex(0x353942);
            c.switch_thumb = hex(0xEEF0F4);
            c.progress_bar = hex(0x2B8CF6);
            c.scrollbar = hex(0x16181D);
            c.scrollbar_thumb = hex(0x3A3E48);
            c.scrollbar_thumb_hover = hex(0x4E5462);
        } else {
            c.background = hex(0xF6F7FA);
            c.foreground = hex(0x181B20);
            c.muted = hex(0xE8EAEE);
            c.muted_foreground = hex(0x5F6775);
            c.secondary = hex(0xFFFFFF);
            c.secondary_hover = hex(0xF0F2F6);
            c.secondary_active = hex(0xE4E8F0);
            c.secondary_foreground = hex(0x181B20);
            c.border = hex(0xE1E5EE);
            c.input = hex(0xCFD4DE);
            c.popover = hex(0xFFFFFF);
            c.popover_foreground = hex(0x181B20);
            c.accent = hex(0xECEFF4);
            c.accent_foreground = hex(0x181B20);
            c.ring = hex(0x0067C0);

            c.sidebar = hex(0xEEF1F6);
            c.sidebar_foreground = hex(0x22262E);
            c.sidebar_border = hex(0xE1E5EE);
            c.sidebar_accent = hex(0xE5E9F0);
            c.sidebar_accent_foreground = hex(0x181B20);
            c.sidebar_primary = hex(0x0067C0);
            c.sidebar_primary_foreground = hex(0xFFFFFF);

            c.primary = hex(0x0067C0);
            c.primary_hover = hex(0x1975C5);
            c.primary_active = hex(0x005AA8);
            c.primary_foreground = hex(0xFFFFFF);

            c.button_primary = hex(0x0067C0);
            c.button_primary_hover = hex(0x1975C5);
            c.button_primary_active = hex(0x005AA8);
            c.button_primary_foreground = hex(0xFFFFFF);

            c.button_secondary = hex(0xFFFFFF);
            c.button_secondary_hover = hex(0xF4F5F7);
            c.button_secondary_active = hex(0xE9ECF0);
            c.button_secondary_foreground = hex(0x181B20);

            c.button = hex(0xFFFFFF);
            c.button_hover = hex(0xF4F5F7);
            c.button_active = hex(0xE9ECF0);
            c.button_foreground = hex(0x181B20);

            c.list = hex(0xFFFFFF);
            c.list_even = hex(0xFAFBFD);
            c.list_hover = hex(0xF2F4F8);
            c.list_active = hex(0xE6F1FC);
            c.list_active_border = hex(0x94C5F4);
            c.list_head = hex(0xF3F5F8);

            c.table = hex(0xFFFFFF);
            c.table_even = hex(0xFAFBFD);
            c.table_hover = hex(0xF2F4F8);
            c.table_active = hex(0xE6F1FC);
            c.table_active_border = hex(0x94C5F4);
            c.table_head = hex(0xF3F5F8);
            c.table_head_foreground = hex(0x5F6775);
            c.table_row_border = hex(0xEBEEF3);

            c.title_bar = hex(0xEEF1F6);
            c.title_bar_border = hex(0xE1E5EE);
            c.status_bar = hex(0xEEF1F6);
            c.status_bar_border = hex(0xE1E5EE);

            c.switch = hex(0xC9CFD9);
            c.switch_thumb = hex(0xFFFFFF);
            c.progress_bar = hex(0x0067C0);
            c.scrollbar = hex(0xF6F7FA);
            c.scrollbar_thumb = hex(0xC3C8D2);
            c.scrollbar_thumb_hover = hex(0xA6ADBA);
        }
    });
}
