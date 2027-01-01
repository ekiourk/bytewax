from typing import List

import bytewax.operators as op
from bytewax.dataflow import Dataflow
from bytewax.testing import TestingSink, TestingSource, cluster_main

_ITEMS = 100_000


def build_fan_out_sinks_dataflow(outs: List[List[int]]) -> Dataflow:
    flow = Dataflow("fan_out_sinks")
    s = op.input("inp", flow, TestingSource(range(_ITEMS), 1000))
    s = op.redistribute("redistribute", s)
    # Every sink reads the same stream directly, so items are still
    # shared between sinks when each one unwraps them for Python.
    for i, out in enumerate(outs):
        op.output(f"out_{i}", s, TestingSink(out))
    return flow


def run_fan_out_sinks_dataflow(
    entry_point, flow: Dataflow, outs: List[List[int]]
) -> None:
    entry_point(flow)
    for out in outs:
        # Workers interleave their output, so the order is not stable.
        assert sorted(out) == list(range(_ITEMS))
        out.clear()


def test_output_fan_out(entry_point):
    outs: List[List[int]] = [[], [], []]
    flow = build_fan_out_sinks_dataflow(outs)
    run_fan_out_sinks_dataflow(entry_point, flow, outs)


def _cluster_main_4thread(flow: Dataflow) -> None:
    cluster_main(flow, [], 0, worker_count_per_proc=4)


def test_output_fan_out_4thread_benchmark(benchmark):
    outs: List[List[int]] = [[], [], []]
    flow = build_fan_out_sinks_dataflow(outs)
    benchmark(lambda: run_fan_out_sinks_dataflow(_cluster_main_4thread, flow, outs))
