"""Настройка локального окружения Spark на Windows.

Ожидаемая раскладка каталогов (всё портативно, без установки в систему):

    BigData HomeWork/
        tools/
            jdk-17.*/          # Eclipse Temurin JDK 17 (zip-дистрибутив)
            hadoop/bin/        # winutils.exe + hadoop.dll (нужны Spark для записи файлов на Windows)
            venv/              # Python-окружение с pyspark и прочими пакетами
        datasets/              # скачанные наборы данных
        BigDataProc_HomeWorks/
            solutions/common/spark_env.py   <- этот файл

Любой путь можно переопределить переменными окружения JAVA_HOME / HADOOP_HOME /
BIGDATA_DATASETS, если раскладка у вас другая.
"""
import glob
import os
import sys
from pathlib import Path

HW_REPO = Path(__file__).resolve().parents[2]          # .../BigDataProc_HomeWorks
ROOT = HW_REPO.parent                                   # .../BigData HomeWork
TOOLS = HW_REPO / "tools"
DATASETS = Path(os.environ.get("BIGDATA_DATASETS", HW_REPO / "solutions"))
PRACTICE = ROOT / "BigDataProcSystems_practice"


def _setup_env():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
    if "JAVA_HOME" not in os.environ:
        jdks = sorted(glob.glob(str(TOOLS / "jdk-17*")))
        if not jdks:
            raise RuntimeError("JDK 17 не найден: укажите JAVA_HOME или распакуйте JDK в " + str(TOOLS))
        os.environ["JAVA_HOME"] = jdks[-1]
    if os.name == "nt" and "HADOOP_HOME" not in os.environ:
        os.environ["HADOOP_HOME"] = str(TOOLS / "hadoop")
    if os.name == "nt":
        hadoop_bin = str(Path(os.environ["HADOOP_HOME"]) / "bin")
        if hadoop_bin not in os.environ["PATH"]:
            os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ["PATH"]
    # Драйвер и воркеры должны использовать один и тот же интерпретатор
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    # Явный SPARK_HOME убирает ложное предупреждение find_spark_home про пробел в пути
    import pyspark
    os.environ.setdefault("SPARK_HOME", os.path.dirname(pyspark.__file__))


def get_spark(app_name, master="local[*]", driver_memory="4g", packages=None, extra_conf=None):
    """Создаёт SparkSession для локального запуска."""
    _setup_env()
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # На Windows переиспользуемый Python-воркер после досрочно прерванного take()
        # остаётся с непрочитанными данными, и следующая задача падает с
        # "Python worker exited unexpectedly". Без переиспользования этого нет.
        .config("spark.python.worker.reuse", "false")
    )
    if master.startswith("local"):
        builder = (builder
                   .config("spark.driver.host", "127.0.0.1")
                   .config("spark.driver.bindAddress", "127.0.0.1"))
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def file_uri(path):
    """Локальный путь -> строка вида file:///C:/... для Spark.

    Path.as_uri() не подходит: он кодирует пробел как %20, а Hadoop экранирует
    строку пути сам, и получилось бы двойное кодирование.
    """
    return "file:///" + Path(path).resolve().as_posix().lstrip("/")
