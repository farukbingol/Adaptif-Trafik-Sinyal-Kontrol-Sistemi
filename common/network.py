"""Ağdan kavşak bazlı ölçüm şeritlerini çıkarır (sumolib).

Sinyalin kontrol ettiği son kenarlar çoğu yaklaşımda çok kısadır (6-40 m); kuyruk
oradan taşınca görünmez olur. Bu yüzden her yaklaşımı stop çizgisinden geriye doğru
QUEUE_RANGE_M metre boyunca izleyip şeritlerini toplarız. Kurallar:
  - yalnız düz devam eden kenara çıkılır (doğrultu farkı < STRAIGHT_DEG): ara sokaklar,
    U dönüşleri ve bölünmüş yolun karşı yönü alınmaz; birden çok aday varsa aynı isimli seçilir
  - kavşağın kendi çıkış kenarlarına girilmez
  - başka bir sinyalize kavşağa varınca durulur (bir araç iki kavşakta sayılmaz)
"""
import math

import sumolib

STRAIGHT_DEG = 45   # geriye yürürken izin verilen en büyük doğrultu farkı


def load_net(path):
    return sumolib.net.readNet(str(path))


def _heading(a, b):
    return math.degrees(math.atan2(b[1] - a[1], b[0] - a[0]))


def _turn_deg(pred, edge):
    """pred kenarının sonundan edge kenarının başına geçişteki dönüş açısı (0 = düz)."""
    ps, es = pred.getShape(), edge.getShape()
    d = abs(_heading(ps[-2], ps[-1]) - _heading(es[0], es[1])) % 360
    return min(d, 360 - d)


def _own_nodes(tls):
    return {lane.getEdge().getToNode().getID() for lane, _, _ in tls.getConnections()}


def approach_lane_groups(net, tls_id, range_m):
    """{stop çizgisindeki kenar: [o yaklaşımın range_m içindeki şeritleri]}"""
    tls = net.getTLSSecure(tls_id)
    own = _own_nodes(tls)
    groups = {}
    start_edges = {lane.getEdge() for lane, _, _ in tls.getConnections()}
    for edge in start_edges:
        lanes = groups.setdefault(edge.getID(), set())
        lanes.update(l.getID() for l in edge.getLanes() if l.allows("passenger"))
        frontier, seen = [(edge, edge.getLength())], {edge.getID()}
        while frontier:
            e, dist = frontier.pop()
            if dist >= range_m:
                continue
            node = e.getFromNode()
            if node.getType() == "traffic_light" and node.getID() not in own:
                continue   # komşu sinyalize kavşağın bölgesine girme
            preds = [p for p in e.getIncoming()
                     if not p.isSpecial() and p.allows("passenger")
                     and p.getFromNode().getID() not in own
                     and _turn_deg(p, e) < STRAIGHT_DEG]
            same = [p for p in preds if e.getName() and p.getName() == e.getName()]
            for up in same or (preds if len(preds) == 1 else []):
                if up.getID() in seen:
                    continue
                seen.add(up.getID())
                lanes.update(l.getID() for l in up.getLanes() if l.allows("passenger"))
                frontier.append((up, dist + up.getLength()))
    return {e: sorted(ls) for e, ls in groups.items()}


def approach_lanes(net, tls_id, range_m):
    """tls_id kavşağının tüm yaklaşımlarındaki ölçüm şeritleri (tekrarsız)."""
    return sorted({l for ls in approach_lane_groups(net, tls_id, range_m).values() for l in ls})
