"""Eşik tabanlı sinyal kontrol mantığı (ML/RL yok).

Saf Python: TraCI'ya da Kafka'ya da bağımlı değildir. Hem Kafka'sız prototip
(experiments/run_sim.py --mode adaptive) hem de controller servisi bu modülü kullanır.

Akış, her kavşak için her pencerede:
  1) Seviye: ana yol ve yan yol için ayrı ayrı DÜŞÜK / ORTA / YÜKSEK
       YÜKSEK  şerit başına kuyruk >= Q_HIGH  veya  ortalama bekleme >= W_HIGH
       DÜŞÜK   şerit başına kuyruk <  Q_LOW   ve   ortalama bekleme <  W_LOW
       ORTA    arası
  2) İstenen plan (hysteresis: uzun plana YÜKSEK'te girilir, ancak DÜŞÜK'te çıkılır)
       fixed     -> main_long  ana YÜKSEK, yan YÜKSEK değil, ana baskı >= oran x yan baskı
       fixed     -> side_long  yan YÜKSEK, ana YÜKSEK değil, yan baskı >= oran x ana baskı
       main_long -> fixed      ana DÜŞÜK'e indi
       side_long -> fixed      yan DÜŞÜK'e indi ya da ana YÜKSEK oldu (ana koridoru koru)
     (baskı = şerit başına kuyruk)
  3) İstenen plan N_CONSEC ardışık pencere boyunca aynı kalırsa ve son değişiklikten
     bu yana en az MIN_INTERVAL saniye geçtiyse karar verilir.
Kararın sinyale uygulanması (çevrim sınırında) bu modülün işi değildir.
"""
from dataclasses import dataclass

LOW, MEDIUM, HIGH = "low", "medium", "high"


@dataclass(frozen=True)
class Thresholds:
    q_high: float
    q_low: float
    w_high: float
    w_low: float
    pressure_ratio: float
    n_consec: int
    min_interval: float
    base: str
    main: str
    side: str

    @classmethod
    def from_cfg(cls, cfg):
        return cls(
            q_high=float(cfg["CTRL_Q_HIGH"]), q_low=float(cfg["CTRL_Q_LOW"]),
            w_high=float(cfg["CTRL_W_HIGH"]), w_low=float(cfg["CTRL_W_LOW"]),
            pressure_ratio=float(cfg["CTRL_PRESSURE_RATIO"]),
            n_consec=int(cfg["CTRL_N_CONSEC"]),
            min_interval=float(cfg["CTRL_MIN_INTERVAL_SEC"]),
            base=cfg["FIXED_PROGRAM"], main=cfg["CTRL_MAIN_PROGRAM"], side=cfg["CTRL_SIDE_PROGRAM"],
        )


def level(ind, th):
    q, w = ind["queue_per_lane"], ind["wait_mean"]
    if q >= th.q_high or w >= th.w_high:
        return HIGH
    if q < th.q_low and w < th.w_low:
        return LOW
    return MEDIUM


class JunctionController:
    """Tek kavşağın kontrol durumu."""

    def __init__(self, name, th):
        self.name, self.th = name, th
        self.plan = th.base
        self.last_switch = float("-inf")
        self.candidate, self.count = None, 0

    def _desired(self, lm, ls, pm, ps):
        th = self.th
        main_wins = lm == HIGH and ls != HIGH and pm >= th.pressure_ratio * ps
        side_wins = ls == HIGH and lm != HIGH and ps >= th.pressure_ratio * pm
        if self.plan == th.base:
            return th.main if main_wins else th.side if side_wins else th.base
        if self.plan == th.main:
            return th.base if lm == LOW or side_wins else th.main
        # side_long
        return th.base if ls == LOW or lm == HIGH else th.side

    def update(self, t, main, side):
        """Bir pencere sonucu işler. Dönüş: (seviyeler, karar ya da None)."""
        # Seviye etiketi mesajda varsa (Spark hesapladı) onu kullan, yoksa aynı kuralla hesapla
        lm = main.get("level") or level(main, self.th)
        ls = side.get("level") or level(side, self.th)
        want = self._desired(lm, ls, main["queue_per_lane"], side["queue_per_lane"])
        levels = {"main": lm, "side": ls, "want": want}
        if want == self.plan:
            self.candidate, self.count = None, 0
            return levels, None
        self.count = self.count + 1 if want == self.candidate else 1
        self.candidate = want
        if self.count < self.th.n_consec or t - self.last_switch < self.th.min_interval:
            return levels, None
        decision = {"tls": self.name, "time": t, "from": self.plan, "to": want,
                    "level_main": lm, "level_side": ls,
                    "qpl_main": round(main["queue_per_lane"], 2), "qpl_side": round(side["queue_per_lane"], 2),
                    "wait_main": round(main["wait_mean"], 1), "wait_side": round(side["wait_mean"], 1)}
        self.plan, self.last_switch = want, t
        self.candidate, self.count = None, 0
        return levels, decision
