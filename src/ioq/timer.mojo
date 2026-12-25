from src.ioq.types import OpToken


comptime TimerCallback = def(UInt64, OpToken) thin -> None


def _noop_timer_cb(timer_id: UInt64, token: OpToken):
    pass


struct TimerEntry(Copyable, Equatable, Movable):
    """Entry stored in `TimerQueue`'s binary min-heap."""

    var deadline_ns: UInt64
    var timer_id: UInt64
    var token: OpToken
    var has_callback: Bool
    var callback: TimerCallback

    def __init__(
        out self,
        deadline_ns: UInt64,
        timer_id: UInt64,
        token: OpToken = OpToken(0),
    ):
        self.deadline_ns = deadline_ns
        self.timer_id = timer_id
        self.token = token
        self.has_callback = False
        self.callback = _noop_timer_cb

    def __init__(
        out self,
        deadline_ns: UInt64,
        timer_id: UInt64,
        token: OpToken,
        callback: TimerCallback,
    ):
        self.deadline_ns = deadline_ns
        self.timer_id = timer_id
        self.token = token
        self.has_callback = True
        self.callback = callback

    def __eq__(self, other: Self) -> Bool:
        return (
            self.deadline_ns == other.deadline_ns
            and self.timer_id == other.timer_id
            and self.token == other.token
            and self.has_callback == other.has_callback
        )

    def fire(self):
        """Invoke the timer's callback if one was registered."""
        if self.has_callback:
            self.callback(self.timer_id, self.token)


def _timer_less(a: TimerEntry, b: TimerEntry) -> Bool:
    if a.deadline_ns != b.deadline_ns:
        return a.deadline_ns < b.deadline_ns
    return a.timer_id < b.timer_id


struct TimerQueue(Movable):
    """Binary min-heap of `(deadline_ns, timer_id, token/callback)` entries."""

    var _heap: List[TimerEntry]
    var _next_id: UInt64

    def __init__(out self, capacity: Int = 64):
        self._heap = List[TimerEntry](capacity=capacity)
        self._next_id = 1

    def len(self) -> Int:
        return len(self._heap)

    def is_empty(self) -> Bool:
        return len(self._heap) == 0

    def clear(mut self):
        self._heap.clear()

    def _sift_up(mut self, start_idx: Int):
        var idx = start_idx
        while idx > 0:
            var parent = (idx - 1) // 2
            if _timer_less(self._heap[idx], self._heap[parent]):
                self._heap.swap_elements(idx, parent)
                idx = parent
            else:
                break

    def _sift_down(mut self, start_idx: Int):
        var idx = start_idx
        var n = len(self._heap)
        while True:
            var left = 2 * idx + 1
            if left >= n:
                break
            var smallest = left
            var right = left + 1
            if right < n and _timer_less(self._heap[right], self._heap[left]):
                smallest = right
            if _timer_less(self._heap[smallest], self._heap[idx]):
                self._heap.swap_elements(idx, smallest)
                idx = smallest
            else:
                break

    def _push_entry(mut self, var entry: TimerEntry) -> UInt64:
        var tid = entry.timer_id
        self._heap.append(entry^)
        self._sift_up(len(self._heap) - 1)
        return tid

    def schedule(
        mut self,
        deadline_ns: UInt64,
        token: OpToken = OpToken(0),
    ) -> UInt64:
        """Schedule a timer at `deadline_ns` and return its assigned `timer_id`."""
        var tid = self._next_id
        self._next_id += 1
        return self._push_entry(TimerEntry(deadline_ns, tid, token))

    def schedule(
        mut self,
        deadline_ns: UInt64,
        token: OpToken,
        callback: TimerCallback,
    ) -> UInt64:
        """Schedule a timer with a callback at `deadline_ns` and return `timer_id`."""
        var tid = self._next_id
        self._next_id += 1
        return self._push_entry(TimerEntry(deadline_ns, tid, token, callback))

    def schedule_after(
        mut self,
        now_ns: UInt64,
        delay_ns: UInt64,
        token: OpToken = OpToken(0),
    ) -> UInt64:
        """Schedule a timer `delay_ns` nanoseconds after `now_ns` (saturating)."""
        var deadline = (
            UInt64.MAX
            if delay_ns > UInt64.MAX - now_ns
            else now_ns + delay_ns
        )
        return self.schedule(deadline, token)

    def schedule_after(
        mut self,
        now_ns: UInt64,
        delay_ns: UInt64,
        token: OpToken,
        callback: TimerCallback,
    ) -> UInt64:
        """Schedule a timer with callback `delay_ns` after `now_ns` (saturating)."""
        var deadline = (
            UInt64.MAX
            if delay_ns > UInt64.MAX - now_ns
            else now_ns + delay_ns
        )
        return self.schedule(deadline, token, callback)

    def next_deadline_ns(self) -> Optional[UInt64]:
        """Return the earliest deadline in nanoseconds, or `None` if empty."""
        if len(self._heap) == 0:
            return None
        return self._heap[0].deadline_ns

    def peek(self) -> Optional[TimerEntry]:
        """Return a copy of the earliest timer entry without removing it."""
        if len(self._heap) == 0:
            return None
        return self._heap[0].copy()

    def pop(mut self) -> Optional[TimerEntry]:
        """Remove and return the earliest timer entry, or `None` if empty."""
        var n = len(self._heap)
        if n == 0:
            return None
        if n == 1:
            return self._heap.pop()
        self._heap.swap_elements(0, n - 1)
        var top = self._heap.pop()
        self._sift_down(0)
        return top^

    def pop_expired(mut self, now_ns: UInt64, mut out: List[TimerEntry]) -> Int:
        """Pop all timers with `deadline_ns <= now_ns` into `out` and return count."""
        var count = 0
        while len(self._heap) > 0 and self._heap[0].deadline_ns <= now_ns:
            var entry = self.pop()
            if entry:
                out.append(entry.take())
                count += 1
        return count

    def cancel(mut self, timer_id: UInt64) -> Bool:
        """Cancel the timer with `timer_id`. Returns True if found and removed."""
        var n = len(self._heap)
        for i in range(n):
            if self._heap[i].timer_id == timer_id:
                var last = n - 1
                if i == last:
                    _ = self._heap.pop()
                    return True
                self._heap.swap_elements(i, last)
                _ = self._heap.pop()
                if i > 0 and _timer_less(self._heap[i], self._heap[(i - 1) // 2]):
                    self._sift_up(i)
                else:
                    self._sift_down(i)
                return True
        return False
