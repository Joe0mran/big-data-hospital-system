"""
Dirty-data injection for testing NiFi.
Owner: M2

TODO (Day 2, 2 h): about 5% bad records: ' icu ' as department, repeated event_id, null patient_id,
negative wait, unknown department. Log exactly what was injected.
"""

def make_dirty(events, ratio):
    raise NotImplementedError
