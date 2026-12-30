"""Record raw barrier durations only when every increment of the histogram is isolated."""
import math
import threading
from metrics import BARRIER, INFLIGHT, snapshot

url = 'http://127.0.0.1:1234/metrics?include=' + BARRIER + '&include=' + INFLIGHT

class BarrierSeries:
    def __init__(self, db_id, before):
        self.db_id = str(db_id)
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.collect, daemon=True)
        self.seq = []
        self.errors = []
        self.add(before)
        self.thread.start()

    def add(self, sample):
        values = {k: v for k, labels, v in sample["samples"] if labels.get('database_id') == self.db_id}
        point = [sample['time'], int(values[BARRIER + '_count']), values[BARRIER + '_sum'], values.get(INFLIGHT)]
        if not self.seq or point[1:] != self.seq[-1][1:]:
            self.seq.append(point)

    def collect(self):
        while not self.done.wait(0.20):
            try:
                self.add(snapshot(url,timeout=3))
            except Exception as e:
                self.errors.append(type(e).__name__)

    def stop(self):
        self.done.set()
        self.thread.join(timeout=5)

    def result(self, after):
        self.add(after)
        durations = []
        missed = 0
        for a,b in zip(self.seq,self.seq[1:]):
            n = b[1] - a[1]
            if n==1:
                durations.append(b[2]-a[2])
            elif n>1:
                missed += n
            elif n<0:
                raise ValueError("Barrier count reset")
        peak = max((p[3] for p in self.seq if p[3] is not None), default=None)
        ms = sorted(d*1000 for d in durations)
        return dict(isolated_barriers=len(ms),coalesced_barriers=missed,
                    peak_inflight_observed=peak,scrape_errors=len(self.errors),
                    empirical_p99_ms=ms[math.ceil(len(ms)*.99)-1] if ms and not missed else None)
