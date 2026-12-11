""" pytest 根配置：保证从任意调用目录运行时都能导入 /workspace 下的包。 """

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
