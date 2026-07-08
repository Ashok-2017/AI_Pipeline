"""The Dagster code location: assets + a job.

    dagster dev -m pipeline.definitions      # http://localhost:3000

There is no Ray wired in yet. When you add a Ray resource (see resources.py),
register it here under `resources={...}`. Add a schedule/sensor too if you wire
one (bonus).
"""
from __future__ import annotations
import dagster as dg

from pipeline import assets

from dangster import resource

import ray


all_assets = dg.load_assets_from_modules([assets])

enrich_job = dg.define_asset_job("enrich_job", selection="*")

defs = dg.Definitions(
    assets=all_assets,
    jobs=[enrich_job],
)

class RayResource:
    def __init__(self, address: str | None = None):
        self.address = address
        self._intialized = False

    def init(self):
        if not ray.is_intialized():
            ray.init(address=self.address)
            self._intialized = True
    def shutdown(self):
        if self._intialized:
            ray.shutdown()
            self._intialized = False
            
@resource(config_schema={"address": str})
def ray_cluster(context):
    address = context.resource_config.get("address")
    r = RayResource(address=address) 
    r.init()
    return r                         
