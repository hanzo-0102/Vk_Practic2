#!/usr/bin/env python3
import heapq
import math
import os

from PIL import Image, ImageDraw, ImageFont

SCALE = 1.7
W, H = 1100, 1080

FONT_DIR = "C:/Windows/Fonts"
FONT_REG = os.path.join(FONT_DIR, "segoeui.ttf")
FONT_BOLD = os.path.join(FONT_DIR, "segoeuib.ttf")


def font(size, bold=False):
    path = FONT_BOLD if bold else FONT_REG
    try:
        return ImageFont.truetype(path, size)
    except OSError:
        return ImageFont.load_default(size=size)


def s(v):
    return int(v * SCALE)


BLUE = ("#dae8fc", "#6c8ebf")
ORANGE = ("#ffe6cc", "#d79b00")
GREEN = ("#d5e8d4", "#82b366")
PURPLE = ("#e1d5e7", "#9673a6")
RED = ("#f8cecc", "#b85450")
GRAY = ("#f5f5f5", "#666666")

NODES = {
    "src1": (40, 90, 180, 70, BLUE, "IoT-датчики",
             ["temperature / humidity", "pressure"]),
    "src2": (250, 90, 180, 70, BLUE, "Clickstream", ["web / mobile SDK"]),
    "src3": (460, 90, 180, 70, BLUE, "Телеметрия сервисов", ["агенты на хостах"]),
    "kafka": (200, 250, 280, 90, ORANGE, "Apache Kafka · events.raw",
              ["3 партиции · ключ = device_id", "KRaft · at-least-once"]),
    "ckpt": (700, 250, 250, 90, GRAY, "MinIO: checkpoints",
             ["offset'ы и state Spark", "ровно-однократная обработка"]),
    "stream": (40, 400, 300, 130, GREEN, "Spark Structured Streaming",
               ["speed layer", "JSON-схема · event-time watermark 10 мин",
                "dropDuplicatesWithinWatermark(event_id)",
                "минутные окна · avg / p95"]),
    "batch": (420, 400, 300, 130, GREEN, "Spark Batch (ночью)",
              ["batch layer", "replay bronze → silver",
               "пересчёт суточных агрегатов", "сверка stream vs batch"]),
    "dlq": (790, 400, 170, 100, GRAY, "Kafka · events.dlq",
            ["битый JSON", "опоздание > watermark", "ручной разбор"]),
    "bronze": (40, 580, 300, 90, PURPLE, "Iceberg · bronze.events",
               ["MinIO (S3)", "сырьё как есть, ничего не теряем",
                "партиции days(event_time)"]),
    "silver": (40, 710, 300, 100, PURPLE, "Iceberg · silver.events",
               ["MinIO (S3)", "дедуп по event_id (MERGE)",
                "days(event_time) / bucket(device_id)"]),
    "gold": (420, 730, 300, 100, PURPLE, "Iceberg · gold.daily_metrics",
             ["MinIO (S3)", "точные суточные агрегаты",
              "партиция report_date"]),
    "trino": (790, 710, 170, 100, GREEN, "Trino",
              ["SQL по Iceberg", "REST catalog"]),
    "pg_rt": (40, 850, 300, 80, RED, "PostgreSQL · realtime_metrics_1m",
              ["PK (window_start, device_type)", "upsert без дублей"]),
    "pg_daily": (420, 880, 300, 80, RED, "PostgreSQL · daily_reports",
                 ["точные суточные отчёты", "+ reconciliation_log"]),
    "grafana": (40, 970, 300, 60, RED, "Grafana", ["живой дашборд"]),
    "bi": (420, 990, 300, 60, RED, "BI / отчёты", ["ежедневная выгрузка"]),
    "analyst": (790, 880, 170, 80, RED, "Аналитик",
                ["произвольные SQL-запросы"]),
}

EDGES = [
    ("src1", "kafka", "MQTT → producer (JSON)", False),
    ("src2", "kafka", "HTTP → producer (JSON)", False),
    ("src3", "kafka", "агенты → producer", False),
    ("kafka", "stream", "readStream · ключ = device_id · at-least-once", False),
    ("stream", "bronze", "append · сырьё как есть", False),
    ("bronze", "silver", "MERGE по event_id · дедуп", False),
    ("stream", "pg_rt", "минутные окна · upsert", False),
    ("stream", "dlq", "битый JSON / опоздание > 10 мин", False),
    ("stream", "ckpt", "offset + state (checkpoint)", False),
    ("ckpt", "stream", "восстановление после рестарта", True),
    ("silver", "batch", "replay bronze за сутки", False),
    ("batch", "gold", "агрегаты · overwrite partition", False),
    ("batch", "pg_daily", "JDBC upsert (ON CONFLICT)", False),
    ("dlq", "batch", "переигрывание поздних", True),
    ("pg_rt", "grafana", "SQL · задержка < 1 мин", False),
    ("pg_daily", "bi", "SQL / выгрузка отчётов", False),
    ("silver", "trino", "Iceberg REST catalog", False),
    ("gold", "trino", "Iceberg REST catalog", False),
    ("trino", "analyst", "ad-hoc SQL", False),
]

LEGEND = [
    (BLUE, "Источники данных (IoT, web, агенты)"),
    (ORANGE, "Kafka — шина событий и DLQ"),
    (GREEN, "Обработка (Spark, Trino)"),
    (PURPLE, "Lakehouse: Iceberg в MinIO"),
    (RED, "Serving: PostgreSQL, Grafana, BI"),
    (GRAY, "Инфраструктура: checkpoints, DLQ"),
]

GRID = 10
PAD = 10
OFFSET = 18


def wrap(text, fnt, max_width):
    words = text.split()
    lines, current = [], ""
    for word in words:
        probe = f"{current} {word}".strip()
        if fnt.getlength(probe) <= max_width or not current:
            current = probe
        else:
            lines.append(current)
            current = word
    if current:
        lines.append(current)
    return lines


def draw_box(draw, node):
    x, y, w, h, (fill, stroke), title, subtitle = node
    draw.rounded_rectangle(
        [s(x), s(y), s(x + w), s(y + h)],
        radius=s(8), fill=fill, outline=stroke, width=max(1, s(1.2)),
    )

    title_font = font(s(11), bold=True)
    sub_font = font(s(8.5))
    pad = s(6)
    inner = s(w) - 2 * pad

    title_lines = wrap(title, title_font, inner)
    sub_lines = []
    for line in subtitle:
        sub_lines.extend(wrap(line, sub_font, inner))

    line_h_t = title_font.getbbox("Ag")[3] + s(1)
    line_h_s = sub_font.getbbox("Ag")[3] + s(1)
    total = len(title_lines) * line_h_t + s(3) + len(sub_lines) * line_h_s

    cy = s(y) + (s(h) - total) / 2
    for line in title_lines:
        draw.text((s(x + w / 2), cy), line, font=title_font,
                  fill="#1a1a1a", anchor="ma")
        cy += line_h_t
    cy += s(3)
    for line in sub_lines:
        draw.text((s(x + w / 2), cy), line, font=sub_font,
                  fill="#333333", anchor="ma")
        cy += line_h_s


def is_blocked(px, py):
    for node in NODES.values():
        nx, ny, nw, nh = node[:4]
        if nx - PAD <= px <= nx + nw + PAD and ny - PAD <= py <= ny + nh + PAD:
            return True
    return False


def to_cell(point):
    return int(round(point[0] / GRID)), int(round(point[1] / GRID))


def cell_point(cell):
    return (cell[0] * GRID, cell[1] * GRID)


def start_end_points(a, b):
    ax, ay, aw, ah = a[:4]
    bx, by, bw, bh = b[:4]
    acx, acy = ax + aw / 2, ay + ah / 2
    bcx, bcy = bx + bw / 2, by + bh / 2
    dx, dy = bcx - acx, bcy - acy

    if abs(dx) >= abs(dy):
        if dx >= 0:
            start = (ax + aw + OFFSET, acy)
            end = (bx - OFFSET, bcy)
            anchor_a, anchor_b = (ax + aw, acy), (bx, bcy)
        else:
            start = (ax - OFFSET, acy)
            end = (bx + bw + OFFSET, bcy)
            anchor_a, anchor_b = (ax, acy), (bx + bw, bcy)
    else:
        if dy >= 0:
            start = (acx, ay + ah + OFFSET)
            end = (bcx, by - OFFSET)
            anchor_a, anchor_b = (acx, ay + ah), (bcx, by)
        else:
            start = (acx, ay - OFFSET)
            end = (bcx, by + bh + OFFSET)
            anchor_a, anchor_b = (acx, ay), (bcx, by + bh)
    return anchor_a, start, end, anchor_b


def astar(start, goal):
    start_cell, goal_cell = to_cell(start), to_cell(goal)
    if is_blocked(*cell_point(start_cell)):
        start_cell = (start_cell[0], max(0, start_cell[1] - 1))
    if is_blocked(*cell_point(goal_cell)):
        goal_cell = (goal_cell[0], max(0, goal_cell[1] - 1))

    directions = [(1, 0), (-1, 0), (0, 1), (0, -1)]
    start_state = (start_cell[0], start_cell[1], 4)
    frontier = [(0.0, 0.0, start_state)]
    came_from = {start_state: None}
    cost_so_far = {start_state: 0.0}

    while frontier:
        _, cost, state = heapq.heappop(frontier)
        cx, cy, direction = state
        if (cx, cy) == goal_cell:
            path = []
            node = state
            while node is not None:
                path.append((node[0], node[1]))
                node = came_from[node]
            return [cell_point(c) for c in reversed(path)]

        for idx, (dx, dy) in enumerate(directions):
            nx, ny = cx + dx, cy + dy
            if not (0 <= nx <= W // GRID and 0 <= ny <= H // GRID):
                continue
            if (nx, ny) != goal_cell and is_blocked(nx * GRID, ny * GRID):
                continue
            turn = 0.0 if direction == 4 or direction == idx else 0.8
            new_cost = cost + 1.0 + turn
            new_state = (nx, ny, idx)
            if new_state not in cost_so_far or new_cost < cost_so_far[new_state]:
                cost_so_far[new_state] = new_cost
                priority = new_cost + abs(goal_cell[0] - nx) + abs(goal_cell[1] - ny)
                came_from[new_state] = state
                heapq.heappush(frontier, (priority, new_cost, new_state))
    return [start, goal]


def segment_blocked(p1, p2):
    length = math.dist(p1, p2)
    steps = max(2, int(length / 4))
    for i in range(1, steps):
        t = i / steps
        x = p1[0] + (p2[0] - p1[0]) * t
        y = p1[1] + (p2[1] - p1[1]) * t
        if is_blocked(x, y):
            return True
    return False


def simplify(points):
    compact = [points[0]]
    for p in points[1:]:
        if abs(p[0] - compact[-1][0]) < 0.5 and abs(p[1] - compact[-1][1]) < 0.5:
            continue
        if len(compact) >= 2:
            a, b = compact[-2], compact[-1]
            if (a[0] == b[0] == p[0]) or (a[1] == b[1] == p[1]):
                compact[-1] = p
                continue
        compact.append(p)

    result = [compact[0]]
    i = 0
    while i < len(compact) - 1:
        j = len(compact) - 1
        while j > i + 1 and segment_blocked(compact[i], compact[j]):
            j -= 1
        result.append(compact[j])
        i = j
    return result


def route(a, b):
    anchor_a, start, end, anchor_b = start_end_points(a, b)
    middle = simplify(astar(start, end))
    return [anchor_a] + middle + [anchor_b]


def point_at_fraction(points, frac):
    segments = []
    total = 0.0
    for p1, p2 in zip(points, points[1:]):
        length = math.dist(p1, p2)
        segments.append((p1, p2, length))
        total += length
    target = total * frac
    for p1, p2, length in segments:
        if target <= length:
            t = target / length if length else 0
            return (p1[0] + (p2[0] - p1[0]) * t, p1[1] + (p2[1] - p1[1]) * t)
        target -= length
    return points[-1]


def draw_arrow(draw, points, dashed=False):
    pts = [(s(x), s(y)) for x, y in points]
    color = "#333333"
    width = max(2, s(1.1))
    if dashed:
        for p1, p2 in zip(pts, pts[1:]):
            length = math.dist(p1, p2)
            steps = max(1, int(length / s(6)))
            for i in range(steps):
                if i % 2:
                    continue
                t0, t1 = i / steps, (i + 0.75) / steps
                a = (p1[0] + (p2[0] - p1[0]) * t0, p1[1] + (p2[1] - p1[1]) * t0)
                b = (p1[0] + (p2[0] - p1[0]) * t1, p1[1] + (p2[1] - p1[1]) * t1)
                draw.line([a, b], fill=color, width=width)
    else:
        draw.line(pts, fill=color, width=width, joint="curve")

    (x1, y1), (x2, y2) = pts[-2], pts[-1]
    angle = math.atan2(y2 - y1, x2 - x1)
    size = s(7)
    left = (x2 - size * math.cos(angle - 0.45), y2 - size * math.sin(angle - 0.45))
    right = (x2 - size * math.cos(angle + 0.45), y2 - size * math.sin(angle + 0.45))
    draw.polygon([(x2, y2), left, right], fill=color)


def rects_overlap(a, b, gap=0):
    return not (
        a[2] + gap <= b[0] or b[2] + gap <= a[0]
        or a[3] + gap <= b[1] or b[3] + gap <= a[1]
    )


def draw_label(draw, text, points, placed):
    fnt = font(s(7.5))
    max_width = s(150)
    lines = wrap(text, fnt, max_width)
    line_h = fnt.getbbox("Ag")[3] + s(1)
    width = max(fnt.getlength(line) for line in lines) + s(6)
    height = len(lines) * line_h + s(4)

    node_rects = [
        (s(n[0]), s(n[1]), s(n[0] + n[2]), s(n[1] + n[3]))
        for n in NODES.values()
    ]

    gap = s(18)
    chosen = None
    for frac in (0.5, 0.35, 0.65, 0.2, 0.8, 0.3, 0.7):
        center = point_at_fraction(points, frac)
        cx = min(max(s(center[0]), width / 2 + 2), s(W) - width / 2 - 2)
        cy = min(max(s(center[1]), height / 2 + 2), s(H) - height / 2 - 2)
        rect = (cx - width / 2, cy - height / 2,
                cx + width / 2, cy + height / 2)
        if any(rects_overlap(rect, other, gap) for other in placed):
            continue
        if any(rects_overlap(rect, node, gap) for node in node_rects):
            continue
        chosen = (cx, cy, rect)
        break

    if chosen is None:
        # запасной поиск: сдвигаем подпись по вертикали вдоль свободного места
        for frac in (0.5, 0.4, 0.6, 0.3, 0.7, 0.25, 0.75):
            center = point_at_fraction(points, frac)
            cx = min(max(s(center[0]), width / 2 + 2), s(W) - width / 2 - 2)
            for dy in (0, -s(26), s(26), -s(48), s(48), -s(70), s(70)):
                cy = min(max(s(center[1]) + dy, height / 2 + 2),
                         s(H) - height / 2 - 2)
                rect = (cx - width / 2, cy - height / 2,
                        cx + width / 2, cy + height / 2)
                if any(rects_overlap(rect, other, gap) for other in placed):
                    continue
                if any(rects_overlap(rect, node, gap) for node in node_rects):
                    continue
                chosen = (cx, cy, rect)
                break
            if chosen is not None:
                break

    if chosen is None:
        center = point_at_fraction(points, 0.5)
        cx = min(max(s(center[0]), width / 2 + 2), s(W) - width / 2 - 2)
        cy = min(max(s(center[1]), height / 2 + 2), s(H) - height / 2 - 2)
        chosen = (cx, cy, (cx - width / 2, cy - height / 2,
                           cx + width / 2, cy + height / 2))

    cx, cy, rect = chosen
    placed.append(rect)
    draw.rounded_rectangle(
        list(rect), radius=s(3), fill="#ffffff",
        outline="#d0d0d0", width=1,
    )
    y = cy - height / 2 + s(2)
    for line in lines:
        draw.text((cx, y), line, font=fnt, fill="#222222", anchor="ma")
        y += line_h


def main():
    img = Image.new("RGB", (s(W), s(H)), "#ffffff")
    draw = ImageDraw.Draw(img)

    draw.text((s(40), s(28)), "Вариант 2 — поток событий без потерь и задвоений (Lambda)",
              font=font(s(16), bold=True), fill="#111111")

    draw.text((s(700), s(20)), "Легенда", font=font(s(11), bold=True), fill="#111111")
    for i, ((fill, stroke), text) in enumerate(LEGEND):
        y = 50 + i * 28
        draw.rounded_rectangle([s(700), s(y), s(720), s(y + 20)],
                               radius=s(4), fill=fill, outline=stroke, width=1)
        draw.text((s(728), s(y + 10)), text, font=font(s(8.5)),
                  fill="#222222", anchor="lm")

    placed = []
    for src, dst, label, dashed in EDGES:
        points = route(NODES[src], NODES[dst])
        draw_arrow(draw, points, dashed)
        draw_label(draw, label, points, placed)

    for node in NODES.values():
        draw_box(draw, node)

    out = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                       "architecture.png")
    img.save(out)
    print(f"saved {out} ({img.size[0]}x{img.size[1]})")


if __name__ == "__main__":
    main()
