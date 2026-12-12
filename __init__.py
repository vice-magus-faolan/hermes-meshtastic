def register(ctx):
    """Register the platform in the active Hermes runtime."""
    from .mesh_gateway.adapter import register as register_platform

    register_platform(ctx)

__all__ = ["register"]
