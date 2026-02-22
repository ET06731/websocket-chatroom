"""聊天室项目的日志工具模块。"""

import logging
import sys


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """创建一个格式统一的 logger 实例。

    Args:
        name: logger 名称，通常传入 ``__name__``。
        level: 日志级别，默认 ``INFO``。

    Returns:
        已配置好格式和输出的 logger 实例。
    """
    logger = logging.getLogger(name)

    if not logger.handlers:
        logger.setLevel(level)

        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(level)

        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger
