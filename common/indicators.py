"""Kavşak göstergeleri: TraCI'dan ham örnekleme + pencereli özet.

İki parça bilerek ayrı tutuldu:
  JunctionSampler  her simülasyon adımında ham ölçüm alır (Aşama 3'te producer'a taşınır)
  WindowAggregator ham ölçümleri kayan pencerelerde özetler (Aşama 3'te Spark'ın işi)

Her kavşak iki gruba ayrılır:
  main  yalnız ana fazda (TLS_MAIN_PHASE) yeşil alan yaklaşımlar
  side  yalnız yan fazda (TLS_SIDE_PHASE) yeşil alan yaklaşımlar
İki fazda da yeşil olan yaklaşımlar (ör. döner kavşağın sürekli akan kolu) karara katılmaz.
"""
from collections import deque

import traci
from traci import constants as tc

from common import network

LANE_VARS = [tc.LAST_STEP_VEHICLE_HALTING_NUMBER, tc.VAR_WAITING_TIME,
             tc.LAST_STEP_MEAN_SPEED, tc.LAST_STEP_VEHICLE_NUMBER, tc.LAST_STEP_OCCUPANCY]
GROUPS = ("main", "side")


def build_groups(net, tls_id, program, main_phase, side_phase, range_m):
    """{'main': {'lanes': [...], 'stopline_lanes': n, 'edges': [...]}, 'side': {...}}"""
    logic = next(l for l in traci.trafficlight.getAllProgramLogics(tls_id) if l.programID == program)
    main_state, side_state = logic.phases[main_phase].state, logic.phases[side_phase].state
    link_idx = {}
    for i, links in enumerate(traci.trafficlight.getControlledLinks(tls_id)):
        for in_lane, _, _ in links:
            link_idx.setdefault(in_lane.rsplit("_", 1)[0], set()).add(i)

    groups = {g: {"lanes": set(), "stopline_lanes": 0, "edges": []} for g in GROUPS}
    for edge, lanes in network.approach_lane_groups(net, tls_id, range_m).items():
        idx = link_idx.get(edge, set())
        in_main = any(main_state[i] in "Gg" for i in idx)
        in_side = any(side_state[i] in "Gg" for i in idx)
        if in_main == in_side:
            continue
        g = groups["main" if in_main else "side"]
        g["lanes"].update(lanes)
        g["stopline_lanes"] += net.getEdge(edge).getLaneNumber()
        g["edges"].append(edge)
    for g in groups.values():
        g["lanes"] = sorted(g["lanes"])
    return groups


class JunctionSampler:
    """Her adımda kavşak/grup başına ham ölçüm (TraCI abonelikleriyle, hızlı)."""

    def __init__(self, groups_by_tls):
        self.groups = groups_by_tls          # {'T1': build_groups(...) çıktısı, ...}
        for gs in groups_by_tls.values():
            for g in gs.values():
                for lane in g["lanes"]:
                    traci.lane.subscribe(lane, LANE_VARS)

    def sample(self):
        res = traci.lane.getAllSubscriptionResults()
        out = {}
        for name, gs in self.groups.items():
            for gname, g in gs.items():
                q = w = sp = n = occ = 0.0
                for lane in g["lanes"]:
                    r = res[lane]
                    veh = r[tc.LAST_STEP_VEHICLE_NUMBER]
                    q += r[tc.LAST_STEP_VEHICLE_HALTING_NUMBER]
                    w += r[tc.VAR_WAITING_TIME]
                    sp += r[tc.LAST_STEP_MEAN_SPEED] * veh
                    n += veh
                    occ += r[tc.LAST_STEP_OCCUPANCY]
                out[(name, gname)] = {
                    "queue": q, "waiting_sum": w, "speed_sum": sp, "vehicles": n,
                    "occupancy": 100.0 * occ / max(len(g["lanes"]), 1),
                    "stopline_lanes": g["stopline_lanes"],
                }
        return out


class WindowAggregator:
    """Kayan pencere: her SLIDE saniyede son WINDOW saniyenin özetini verir."""

    def __init__(self, window_s, slide_s):
        self.window, self.slide = window_s, slide_s
        self.buf = {}

    def add(self, t, samples):
        for key, s in samples.items():
            d = self.buf.setdefault(key, deque())
            d.append((t, s))
            while d and d[0][0] <= t - self.window:
                d.popleft()

    def due(self, t):
        return t >= self.window and t % self.slide == 0

    def summarize(self):
        """{(tls, grup): {queue, queue_per_lane, wait_mean, speed_mean, occupancy}}"""
        out = {}
        for key, d in self.buf.items():
            n = len(d)
            q = sum(s["queue"] for _, s in d) / n
            veh = sum(s["vehicles"] for _, s in d)
            lanes = d[-1][1]["stopline_lanes"]
            out[key] = {
                "queue": q,
                "queue_per_lane": q / max(lanes, 1),
                "wait_mean": sum(s["waiting_sum"] for _, s in d) / veh if veh else 0.0,
                "speed_mean": sum(s["speed_sum"] for _, s in d) / veh if veh else 0.0,
                "occupancy": sum(s["occupancy"] for _, s in d) / n,
            }
        return out
