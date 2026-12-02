"""
Kafka producer: sends simulator events to the raw topics.
Owner: M1

TODO (Day 2, 4 h): confluent-kafka producer that calls simulator.generator.next_events() and
simulator.wait_generator.next_wait_events(). Key = department.
CLI: --mode live|replay  --dirty  (replay: one simulated hour per config simulator.replay_seconds_per_sim_hour).
Rate limit, flush on exit. Topic names come from config/config.yaml.
"""

pass
