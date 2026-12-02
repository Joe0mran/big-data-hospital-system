"""
Patient-flow generator.
Owner: M2

TODO (Day 1, 5 h): admissions peak in the morning, discharges in the afternoon, Mondays heavier.
Track which beds are occupied so a discharge or transfer only uses an occupied bed.
The simulated clock runs at real time or accelerated (config: simulator.mode).
Expose next_events(sim_time) -> list of patient_flow dicts. M1's producer calls it.
"""

def next_events(sim_time):
    """Return the patient_flow events that happen at sim_time."""
    raise NotImplementedError
