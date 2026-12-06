# spark-project

Описание проекта будет добавлено позже.

## Запуск

Нужны Python 3.13 и Docker.

1. Создать окружение и поставить зависимости (версии в `requirements.txt` зафиксированы):

   ```bash
   python -m venv .venv
   # Windows:
   .venv\Scripts\activate
   # Linux/macOS:
   source .venv/bin/activate

   pip install -r requirements.txt
   ```

2. Поднять Spark-кластер (master, 2 worker'а, Spark Connect на порту 15002):

   ```bash
   docker compose up -d
   ```

3. Скачать данные в `data/raw`:

   ```bash
   python -m scripts.download_data   # запускать из корня проекта
   ```

Если добавляете новую библиотеку — после `pip install` обновите файл:
`pip freeze > requirements.txt`.

## Стиль кода

Код форматируется [black](https://black.readthedocs.io/) с настройками по
умолчанию (ставится вместе с `requirements.txt`). Перед коммитом:

```bash
black .           # отформатировать все скрипты
black --check .   # только проверить, ничего не меняя
```

В PyCharm: *Settings → Tools → Black* → включить *On code reformat* и *On save*.
