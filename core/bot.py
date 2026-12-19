"""Compatibility shim: everything lives in ``core.engine``.

Kept so old ``from core.bot import ...`` imports
keep working.
"""

from core.engine import Bot, BotManager, BotState, StateListener, bot_manager

__all__ = ["Bot", "BotManager", "BotState", "StateListener", "bot_manager"]
