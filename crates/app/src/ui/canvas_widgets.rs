use crate::ui::theme::hex;
use dart_engine::{DownloadSnapshot, DownloadStatus, WorkerState};
use gpui_kit::{
    Bounds, ContentMask, IntoElement, PathBuilder, Pixels, Styled, canvas, fill,
    linear_color_stop, linear_gradient, point, px,
};

/// Crisp two-tone vector Dart brand mark matching `dart.ico`, the tray icon, and the browser extension.
pub fn dart_brand_mark(size_px: f32) -> impl IntoElement {
    canvas(
        |_, _, _| {},
        move |bounds, _, window, _cx| {
            let w = bounds.size.width.as_f32();
            let h = bounds.size.height.as_f32();
            if w <= 1.0 || h <= 1.0 {
                return;
            }
            let r = px((w.min(h) * 0.24).clamp(3.0, 12.0));
            window.paint_quad(
                fill(
                    bounds,
                    linear_gradient(
                        135.0,
                        linear_color_stop(hex(0x1A2438), 0.0),
                        linear_color_stop(hex(0x0C101A), 1.0),
                    ),
                )
                .corner_radii(r)
                .border_widths(px(1.0))
                .border_color(hex(0x58B4FF).opacity(0.24)),
            );

            let cx = bounds.left().as_f32() + w * 0.5;
            let cy = bounds.top().as_f32() + h * 0.5;
            let half = w.min(h) * 0.5;
            let pt = |u: f32, v: f32| point(px(cx + u * half), px(cy + v * half));

            let tip = pt(0.58, 0.0);
            let top_wing = pt(-0.44, -0.48);
            let notch = pt(-0.17, 0.0);
            let bot_wing = pt(-0.44, 0.48);

            // Lower facet (electric cobalt)
            let mut lower = PathBuilder::fill();
            lower.move_to(tip);
            lower.line_to(notch);
            lower.line_to(bot_wing);
            lower.close();
            if let Ok(path) = lower.build() {
                window.paint_path(
                    path,
                    linear_gradient(
                        90.0,
                        linear_color_stop(hex(0x155BC4), 0.0),
                        linear_color_stop(hex(0x3898F8), 1.0),
                    ),
                );
            }

            // Upper facet (luminous sky-cyan)
            let mut upper = PathBuilder::fill();
            upper.move_to(tip);
            upper.line_to(top_wing);
            upper.line_to(notch);
            upper.close();
            if let Ok(path) = upper.build() {
                window.paint_path(
                    path,
                    linear_gradient(
                        90.0,
                        linear_color_stop(hex(0x48B0FF), 0.0),
                        linear_color_stop(hex(0xC4EEFF), 1.0),
                    ),
                );
            }
        },
    )
    .w(px(size_px))
    .h(px(size_px))
    .flex_shrink_0()
}

pub fn segment_map_bar(snap: &DownloadSnapshot, height: Pixels, dark: bool) -> impl IntoElement {
    let total = snap.total_bytes;
    let ranges = snap.completed_ranges.clone();
    let workers = snap.workers.clone();
    let seg_total = snap.segments_total;
    let seg_done = snap.segments_done;
    let is_completed = snap.status == DownloadStatus::Completed;
    let is_seeding = snap.status == DownloadStatus::Seeding;
    let is_failed = matches!(snap.status, DownloadStatus::Failed(_));

    let track_bg = if dark { hex(0x242832) } else { hex(0xE3E7EF) };
    let done_color = if is_failed {
        hex(0xDC4C46)
    } else if is_seeding {
        hex(0x1EA896)
    } else if is_completed {
        hex(0x2EA067)
    } else if dark {
        hex(0x2B8CF6)
    } else {
        hex(0x0067C0)
    };
    let inflight_color = if dark { hex(0x58B4FF) } else { hex(0x268CE8) };
    let claimed_color = done_color.opacity(0.20);
    let cursor_color = hex(0xE09B32);

    canvas(
        |_, _, _| {},
        move |bounds, _, window, _cx| {
            let radius = px(4.0);
            window.paint_quad(fill(bounds, track_bg).corner_radii(radius));

            let w = bounds.size.width.as_f32();
            if w <= 1.0 {
                return;
            }
            let left = bounds.left().as_f32();
            let top = bounds.top();
            let bottom = bounds.bottom();

            window.with_content_mask(Some(ContentMask { bounds }), |window| {
                if (is_completed || is_seeding) && ranges.is_empty() {
                    let rect = Bounds::from_corners(
                        point(px(left), top),
                        point(px(left + w), bottom),
                    );
                    window.paint_quad(fill(rect, done_color));
                } else if let Some(tot) = total.filter(|&t| t > 0) {
                    let tot_f = tot as f64;
                    for (s, e) in &ranges {
                        let x0 = left + ((*s as f64 / tot_f) as f32) * w;
                        let x1 = (left + ((*e as f64 / tot_f) as f32) * w).max(x0 + 1.5);
                        let rect = Bounds::from_corners(point(px(x0), top), point(px(x1), bottom));
                        window.paint_quad(fill(rect, done_color));
                    }

                    for wk in &workers {
                        if wk.end <= wk.start {
                            continue;
                        }
                        let x_start = left + ((wk.start as f64 / tot_f) as f32) * w;
                        let x_cur = left + ((wk.current as f64 / tot_f) as f32) * w;
                        let x_end = left + ((wk.end as f64 / tot_f) as f32) * w;

                        if x_end > x_cur + 1.0 && wk.state != WorkerState::Done {
                            let rem_rect = Bounds::from_corners(
                                point(px(x_cur), top),
                                point(px(x_end), bottom),
                            );
                            window.paint_quad(fill(rem_rect, claimed_color));
                        }
                        if x_cur > x_start {
                            let inf_rect = Bounds::from_corners(
                                point(px(x_start), top),
                                point(px(x_cur.max(x_start + 1.5)), bottom),
                            );
                            window.paint_quad(fill(inf_rect, inflight_color));
                        }
                        if wk.state == WorkerState::Downloading || wk.state == WorkerState::Stealing {
                            let cursor_rect = Bounds::from_corners(
                                point(px((x_cur - 0.8).max(left)), top),
                                point(px((x_cur + 1.2).min(left + w)), bottom),
                            );
                            window.paint_quad(fill(cursor_rect, cursor_color));
                        }
                    }
                } else if let (Some(done), Some(tot)) = (seg_done, seg_total.filter(|&t| t > 0)) {
                    let frac = (done as f32 / tot as f32).clamp(0.0, 1.0);
                    let rect = Bounds::from_corners(
                        point(px(left), top),
                        point(px(left + w * frac), bottom),
                    );
                    window.paint_quad(fill(rect, done_color));
                }
            });
        },
    )
    .w_full()
    .h(height)
}

pub fn sparkline_scale_max(history: &[u64]) -> u64 {
    history.iter().copied().max().unwrap_or(0).max(1024)
}

pub fn speed_sparkline(history: &[u64], height: Pixels, dark: bool) -> impl IntoElement {
    // Trim leading zero-padding so short transfers fill the chart width cleanly
    // instead of flat-lining at 0 across most of the plot.
    let samples = if let Some(first_nz) = history.iter().position(|&v| v > 0) {
        let start = first_nz.saturating_sub(1);
        let mut s = history[start..].to_vec();
        if s.len() == 1 {
            s.insert(0, 0);
        }
        s
    } else if history.len() >= 2 {
        history.to_vec()
    } else {
        vec![0u64; 2]
    };

    let bg = if dark { hex(0x13161B) } else { hex(0xF4F6FA) };
    let grid = if dark {
        hex(0x262B36).opacity(0.60)
    } else {
        hex(0xD8DDE7).opacity(0.75)
    };
    let line_color = if dark { hex(0x389BFF) } else { hex(0x0067C0) };

    canvas(
        |_, _, _| {},
        move |bounds, _, window, _cx| {
            window.paint_quad(fill(bounds, bg));

            let w = bounds.size.width.as_f32();
            let h = bounds.size.height.as_f32();
            if w <= 4.0 || h <= 4.0 {
                return;
            }

            for frac in [0.25f32, 0.50, 0.75] {
                let y = bounds.top().as_f32() + h * frac;
                let line_bounds = Bounds::from_corners(
                    point(bounds.left(), px(y)),
                    point(bounds.right(), px(y + 1.0)),
                );
                window.paint_quad(fill(line_bounds, grid));
            }

            let max_val = sparkline_scale_max(&samples) as f32;
            let n = samples.len();
            if n < 2 {
                return;
            }

            let pad_top = 6.0f32;
            let pad_bot = 3.0f32;
            let usable_h = (h - pad_top - pad_bot).max(2.0);
            let left = bounds.left().as_f32();
            let bottom = bounds.bottom().as_f32() - pad_bot;

            let mut pts = Vec::with_capacity(n);
            for (i, &val) in samples.iter().enumerate() {
                let x = left + (i as f32 / (n - 1) as f32) * w;
                let norm = (val as f32 / max_val).clamp(0.0, 1.0);
                let y = bottom - norm * usable_h;
                pts.push(point(px(x), px(y)));
            }

            window.with_content_mask(Some(ContentMask { bounds }), |window| {
                let mut area = PathBuilder::fill();
                area.move_to(pts[0]);
                for p in &pts[1..] {
                    area.line_to(*p);
                }
                area.line_to(point(bounds.right(), bounds.bottom()));
                area.line_to(point(bounds.left(), bounds.bottom()));
                area.close();
                if let Ok(built_area) = area.build() {
                    window.paint_path(
                        built_area,
                        linear_gradient(
                            180.0,
                            linear_color_stop(line_color.opacity(0.28), 0.0),
                            linear_color_stop(line_color.opacity(0.02), 1.0),
                        ),
                    );
                }

                let mut stroke = PathBuilder::stroke(px(1.75));
                stroke.move_to(pts[0]);
                for p in &pts[1..] {
                    stroke.line_to(*p);
                }
                if let Ok(built_stroke) = stroke.build() {
                    window.paint_path(built_stroke, line_color);
                }

                if samples.last().copied().unwrap_or(0) > 0 {
                    if let Some(&last_pt) = pts.last() {
                        let lx = last_pt.x.as_f32();
                        let ly = last_pt.y.as_f32();
                        let halo = Bounds::from_corners(
                            point(px(lx - 4.5), px(ly - 4.5)),
                            point(px(lx + 4.5), px(ly + 4.5)),
                        );
                        window.paint_quad(
                            fill(halo, line_color.opacity(0.25)).corner_radii(px(99.0)),
                        );
                        let dot = Bounds::from_corners(
                            point(px(lx - 2.2), px(ly - 2.2)),
                            point(px(lx + 2.2), px(ly + 2.2)),
                        );
                        window.paint_quad(fill(dot, line_color).corner_radii(px(99.0)));
                    }
                }
            });
        },
    )
    .w_full()
    .h(height)
}
