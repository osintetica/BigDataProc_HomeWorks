# Домашние задания по Сбору и управлению большими данными

**Выполнил студент группы ИУ6-54Б Гайсин М.В.**

## Установка

В Windows установите [uv](https://docs.astral.sh/uv/getting-started/installation/). Затем откройте PowerShell в корне репозитория и выполните:

```powershell
.\setup.ps1
```

Скрипт подготовит окружение для всех работ, скачает недостающие данные и проверит Spark.

## Запуск заданий

| ДЗ | Условие | Решение |
| --- | --- | --- |
| HW1 | [Spark RDD API](spark/docs/BigData_HW1.md) | [Ноутбук](solutions/HW1/hw1_rdd.ipynb) |
| HW2 | [Анализ поездок](spark/docs/BigData_HW2.md) | [Ноутбук](solutions/HW2/hw2_dataframe.ipynb) |
| HW3 | [Потоковая обработка Telegram](spark/docs/BigData_HW3.md) | [Инструкция](solutions/HW3/README.md) |
| HW4 | [Рекомендательная система](spark/docs/BigData_HW4.md) | [Ноутбук](solutions/HW4/hw4_mllib.ipynb) |

Для HW1, HW2 и HW4 откройте ноутбук, выберите ядро `tools\venv\Scripts\python.exe` и запустите ячейки по порядку.
