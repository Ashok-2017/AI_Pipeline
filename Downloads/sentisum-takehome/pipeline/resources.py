"""Dagster resources — currently empty on purpose.

There is no Ray here yet. This is the conventional place to add a resource that
hands your assets a connection to the Ray cluster you stand up in docker-compose,
e.g.:

    import dagster as dg
    from dagster import Definitions
    from .definitions import ray_cluster
    from .assets import my_asset

    defs = Definitions(
           assets=[my_asset],
        resources={
          "ray_cluster": ray_cluster
    }
)

    class RayResource(dg.ConfigurableResource):
        address: str = "ray://ray-head:6379"            
        def get_ray(self):
            import ray
            if not ray.is_initialized():
                ray.init(address=self.address, ignore_reinit_error=True)
            return ray

Then register it in definitions.py (`resources={"ray_cluster": RayResource()}`)
and accept it as a parameter in the assets that need it. How the Dagster process
reaches Ray (a `ray://` client vs. joining the cluster as a driver node) is your
call — note that Ray Data needs the driver ON the cluster.
"""
