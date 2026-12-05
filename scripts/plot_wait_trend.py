"""Wait trend chart (M2): average wait per department over time, from wait_stats."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import matplotlib.pyplot as plt

from scripts.demo import connect, get_table


def read_wait_stats(conn):
    stats = get_table(conn, "SELECT window_start, department, avg_wait_min FROM wait_stats")
    stats["avg_wait_min"] = stats["avg_wait_min"].astype(float)
    return stats


def draw(stats):
    table = stats.pivot_table(index="window_start", columns="department", values="avg_wait_min")
    table = table.rolling(8, min_periods=1).mean()
    table.plot(figsize=(12, 6), linewidth=1.3, title="Average wait per department (2-day smoothing)")
    plt.legend(title="department", loc="center left", bbox_to_anchor=(1, 0.5))
    plt.xlabel("window start (UTC)")
    plt.ylabel("average wait (minutes)")
    plt.tight_layout()
    plt.show()
    
def main():
    conn = connect()
    draw(read_wait_stats(conn))


if __name__ == "__main__":
    main()