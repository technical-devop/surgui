#!/usr/bin/env python3
"""Render only the captured RootModel.View frames, not a simulated UI."""
import hashlib
import json
import re
import sys
from pathlib import Path

import pyte
from PIL import Image, ImageDraw, ImageFont

STATES = (
    ("startup_held_unknown_queue", "01-startup-held-unknown-queue", ("synthetic-held-queue.iso",)),
    ("unknown_membership_toggle_warning", "02-unknown-membership-toggle-warning", ("synthetic-unknown-toggle.iso",)),
    ("persisted_list_failure_resync", "03-persisted-list-failure-resync", ("synthetic-retained-queue.iso", "synthetic-retained-paused.iso")),
)
PALETTE = dict(zip(
    ("black", "red", "green", "brown", "blue", "magenta", "cyan", "white",
     "brightblack", "brightred", "brightgreen", "brightbrown", "brightblue", "brightmagenta", "brightcyan", "brightwhite"),
    ("000000", "cd0000", "00cd00", "cdcd00", "0000ee", "cd00cd", "00cdcd", "e5e5e5",
     "7f7f7f", "ff0000", "00ff00", "ffff00", "5c5cff", "ff00ff", "00ffff", "ffffff"),
))
SGR = re.compile(r"\x1b\[[0-9;]*m")
HEX = re.compile(r"[0-9a-f]{6}\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")
FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"
BOLD_FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def color(value, default):
    if value == "default":
        return "#" + default
    value = PALETTE.get(value, value)
    require(bool(HEX.fullmatch(value)), "unsupported terminal color")
    return "#" + value


def render(stage):
    source = stage / "output"
    dest = stage / "artifact"
    manifest = json.loads((source / "manifest.json").read_text(encoding="utf-8"))
    require(manifest.get("schema") == "surgui-tui-visual-proof/v1" and manifest.get("ci_only") is True, "manifest schema")
    require(manifest.get("surge_version") == "v0.13.1" and SHA.fullmatch(manifest.get("surge_archive_sha256", "")), "source identity")
    require(manifest.get("terminal") == {"columns": 140, "rows": 36, "monospace_font": "DejaVu Sans Mono"}, "terminal geometry")
    states = manifest.get("states")
    require(isinstance(states, list) and len(states) == len(STATES), "state count")
    font = ImageFont.truetype(FONT, 16)
    bold = ImageFont.truetype(BOLD_FONT, 16)
    cell_w = round(font.getlength("M"))
    ascent, descent = font.getmetrics()
    cell_h = ascent + descent
    sanitized_states = []
    for state, (state_id, base, titles) in zip(states, STATES):
        require(state.get("id") == state_id and state.get("png") == base + ".png", "state identity")
        require(state.get("synthetic_titles") == list(titles), "synthetic titles")
        ev = state.get("view_evidence", {})
        fg, bg = ev.get("foreground", ""), ev.get("background", "")
        require(HEX.fullmatch(fg) and HEX.fullmatch(bg), "view colors")
        raw = (source / (base + ".ansi")).read_bytes()
        require(0 < len(raw) <= 4 * 1024 * 1024 and ev.get("bytes") == len(raw), "view size")
        require(ev.get("sha256") == hashlib.sha256(raw).hexdigest(), "view digest")
        text = raw.decode("utf-8", errors="strict")
        require(ev.get("ansi_has_sgr") is True and ev.get("sgr_sequences", 0) > 0 and SGR.search(text), "missing ANSI colors")
        # Refuse unsupported control protocols rather than silently altering the view.
        plain = SGR.sub("", text)
        require(all(ch in "\n\r" or (ord(ch) >= 32 and not 0x7f <= ord(ch) <= 0x9f) for ch in plain), "unsupported terminal control sequence")
        for title in titles:
            require(title in plain, "title absent from captured view")
        screen = pyte.Screen(140, 36)
        stream = pyte.Stream(screen)
        # Bubble Tea's full-frame content uses newlines as line separators.
        stream.feed(text.replace("\r\n", "\n").replace("\n", "\r\n"))
        displayed = "\n".join(screen.display)
        for title in titles:
            require(title in displayed, "title clipped from terminal screen")
        # Warnings must survive actual terminal rendering as well as Go's View assertion.
        if state_id == "unknown_membership_toggle_warning":
            require("Cannot change queued" in displayed, "warning prefix clipped from terminal screen")
        if state_id == "persisted_list_failure_resync":
            require("Could not refresh" in displayed, "warning prefix clipped from terminal screen")
        image = Image.new("RGB", (140 * cell_w, 36 * cell_h), "#" + bg)
        draw = ImageDraw.Draw(image)
        for y in range(36):
            for x in range(140):
                char = screen.buffer[y][x]
                background = color(char.bg, bg)
                if char.reverse:
                    background = color(char.fg, fg)
                x0, y0 = x * cell_w, y * cell_h
                draw.rectangle((x0, y0, x0 + cell_w - 1, y0 + cell_h - 1), fill=background)
        # Draw glyphs only after all backgrounds, so wide glyphs aren't erased
        # when the following continuation cell is filled.
        for y in range(36):
            for x in range(140):
                char = screen.buffer[y][x]
                foreground = color(char.bg, bg) if char.reverse else color(char.fg, fg)
                x0, y0 = x * cell_w, y * cell_h
                if char.data and char.data != " ":
                    draw.text((x0, y0), char.data, font=bold if char.bold else font, fill=foreground)
                if char.underscore:
                    draw.line((x0, y0 + cell_h - 2, x0 + cell_w - 1, y0 + cell_h - 2), fill=foreground)
        image.save(dest / (base + ".png"), format="PNG")
        assertions = state.get("actual_go_assertions", {})
        require(isinstance(assertions, dict) and len(assertions) <= 24, "assertions shape")
        require(all(re.fullmatch(r"[a-z_]+", k) and (type(v) is bool or (type(v) is int and 0 <= v <= 100)) for k, v in assertions.items()), "assertion value")
        sanitized_states.append({"id": state_id, "png": base + ".png", "synthetic_titles": list(titles),
                                 "actual_go_assertions": assertions,
                                 "view_sha256": ev["sha256"], "foreground": fg, "background": bg})
    output = {"schema": "surgui-tui-visual-proof/v1", "ci_only": True,
              "surge_version": "v0.13.1", "surge_archive_sha256": manifest["surge_archive_sha256"],
              "terminal": manifest["terminal"], "states": sanitized_states}
    (dest / "manifest.json").write_text(json.dumps(output, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: render.py STAGE")
    render(Path(sys.argv[1]))
