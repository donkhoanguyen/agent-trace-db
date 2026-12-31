"""Compare outcomes with and without a pattern, inside matched groups. Standard library only."""
import math
import random
from collections import defaultdict


def codes(rows, factor):
    """Number the groups made by one factor, a tuple of column names."""
    seen = {}
    return [seen.setdefault(tuple(r[c] for c in factor), len(seen)) for r in rows], seen


def center(values, groupings, tolerance=1e-10, rounds=5000):
    """Take out the group averages for every factor, in turn, until nothing changes."""
    v = list(values)
    if not groupings:
        mean = sum(v) / len(v)
        return [x - mean for x in v]
    for _ in range(rounds):
        largest = 0
        for code, size in groupings:
            total = [0.0] * len(size)
            for c, x in zip(code, v):
                total[c] += x
            mean = [t / n for t, n in zip(total, size)]
            largest = max(largest, max(map(abs, mean)))
            v = [x - mean[c] for c, x in zip(code, v)]
        if len(groupings) == 1 or largest < tolerance:
            return v
    raise RuntimeError('group averages did not settle')


def t95(groups):
    """Two-sided 95% point of Student's t. Good to 0.02 from 15 groups up."""
    return 1.95996 + 2.3723 / (groups - 1) + 2.8225 / (groups - 1) ** 2


def compare(rows, mark, outcome, factors=(), cluster='task', spread=True):
    """Difference in the outcome, in points, between marked and unmarked sessions.

    With one factor this is the Stage 1.5 estimate: each group gets the weight a*b/(a+b).
    With several factors it is a linear model with one constant per group.
    """
    x = [float(r[mark]) for r in rows]
    y = [float(r[outcome]) for r in rows]
    marked = int(sum(x))
    result = dict(sessions=len(rows), marked=marked, usable=0, points=None, low=None, high=None)
    if marked in (0, len(rows)):
        return result
    groupings, usable, extra = [], [True] * len(rows), 1
    for factor in factors:
        code, seen = codes(rows, factor)
        size, ones = [0] * len(seen), [0.0] * len(seen)
        for c, value in zip(code, x):
            size[c] += 1
            ones[c] += value
        groupings.append((code, size))
        usable = [u and 0 < ones[c] < size[c] for u, c in zip(usable, code)]
        if cluster not in factor:
            extra += len(seen)
    # Marked sessions that share every kind of group with an unmarked one.
    result['usable'] = sum(u and value > 0 for u, value in zip(usable, x))
    x, y = center(x, groupings), center(y, groupings)
    weight = sum(v * v for v in x)
    if weight < 1e-6 or not result['usable']:
        return result
    slope = sum(a * b for a, b in zip(x, y)) / weight
    result['points'] = 100 * slope
    if spread:
        # Sessions on one task are not independent, so add up the errors by task first.
        sums = defaultdict(float)
        for r, a, b in zip(rows, x, y):
            sums[r[cluster]] += a * (b - slope * a)
        g, n = len(sums), len(rows)
        if g < 2 or n <= extra:
            return result
        scale = g / (g - 1) * (n - 1) / (n - extra)
        error = 100 * math.sqrt(scale * sum(s * s for s in sums.values())) / weight
        result |= dict(low=result['points'] - t95(g) * error, high=result['points'] + t95(g) * error)
    return result


def bootstrap(rows, mark, outcome, factors, rounds, seed=1):
    """95% range from drawing whole tasks again at random. A task drawn twice counts as two tasks."""
    by_task = defaultdict(list)
    for r in rows:
        by_task[r['task']].append(r)
    tasks, rng, found = sorted(by_task), random.Random(seed), []
    for _ in range(rounds):
        drawn = [r | {'task': i} for i, t in enumerate(rng.choices(tasks, k=len(tasks))) for r in by_task[t]]
        points = compare(drawn, mark, outcome, factors, spread=False)['points']
        if points is not None:
            found.append(points)
    found.sort()
    return found[int(0.025 * len(found))], found[int(0.975 * len(found)) - 1]


def pairs_needed(differ, gain=None, margin=None):
    """Task pairs for 80% power. differ is the share of pairs where the two arms disagree.

    gain: find a real change of this size, two-sided 5%.
    margin: show the loss is smaller than this, one-sided 5%, if there is no real change.
    """
    if gain is not None:
        return math.ceil((1.95996 + 0.84162) ** 2 * (differ - gain ** 2) / gain ** 2)
    return math.ceil((1.64485 + 0.84162) ** 2 * differ / margin ** 2)
