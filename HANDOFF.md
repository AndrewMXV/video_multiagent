# HANDOFF — vpipe (AI media pipeline), состояние на 2026-07-09

## Что это
Мульти-тенантная событийная платформа: длинное видео → вирусные Shorts-клипы.
Полный конвейер РАБОТАЕТ end-to-end на реальном видео:
`ingest → whisper-транскрипция → LLM-discovery (NVIDIA) → рендер 9:16 (blur-pad)
→ цветные анимированные сабы → лого-водяной знак → SEO-мета + обложка → QA-гейт
(APPROVED/REJECTED) → публикация на YouTube (по команде)`.

Архитектура: Clean Architecture, порты/адаптеры (fake для CI + реальный за env),
транзакционный outbox, идемпотентные воркеры (commit-before-ack, heartbeat,
terminal→DLQ с одной оплатой), config-driven пайплайн (5 цепочек fan-out-join —
все чистый YAML, reducer не менялся с инкремента 4).

## Git-состояние
- **master** = `1836b84` (спека инкремента 9). Инкременты 0–8 смержены
  по-одному squash-коммиту: фундамент → транскрипция → LLM-discovery → рендер
  → сабы → брендинг → мета+обложки → QA+Compliance (+ real-run enablement,
  presentation v2, grouped renders).
- **Текущая ветка `feat/increment-9-publishing`** (НЕ смержена), 3 коммита:
  - `9c165bf` — весь билд паблишинга: порт Publisher, fake + YouTube-адаптер
    (`[youtube]` extra), `mark_published`+`ClipPublished`+миграция 0008,
    таблица `publications` ожила (ORM приведён к миграции-истине,
    drift-guard градация), воркер Publishing (10-й), CLI `vpipe publish
    --limit N` и `vpipe youtube-auth`. 439 тестов зелёные.
  - `9fe80b9` — фикс: сетевые/DNS-ошибки = RetryableError (httplib2 кидает
    plain-исключения; были DLQ). Регрессионные тесты на все маркеры.
  - `e94d65c` — фикс: `pysocks` в youtube-extra — httplib2 МОЛЧА игнорирует
    env-прокси без него (см. «Сеть» ниже).

## ⚠️ НЕЗАКРЫТЫЙ ИНЦИДЕНТ (следующий шаг)
Реальная публикация: **оба видео УЖЕ ЗАГРУЖЕНЫ на канал** —
`fJyH911ShP8` (клип 490-507 «50 Streamers in a Cube Challenge», score 0.88) и
`ZXO0fMe6hAA` (клип 554-570 «How I Trapped 50 Streamers…», score 0.87),
privacy=private. НО задачи ушли в DLQ ПОСЛЕ успешного аплоада: упал
`thumbnails.set` с 403 «The authenticated user doesn't have permissions to
upload and set custom video thumbnails» (аккаунт не верифицирован телефоном —
ожидавшийся benign-refusal), а мои маркеры распознавания ждали слова
«verified» в тексте → не распознали → терминал → `mark_published` НЕ выполнен.

Значит в БД клипы остались `approved`, и **реплей задач загрузит ДУБЛИКАТЫ**.

### Как закрыть (в порядке):
1. **Починить распознавание refusal** в `plugins/publisher_youtube.py::set_thumbnail`:
   правильный подход — после успешного upload ЛЮБАЯ ошибка thumbnail = warning,
   не фейл (квота уже потрачена, видео живо; см. интенцию spec decision #3).
   Минимум — добавить маркеры `doesn't have permissions` + `thumbnails`.
   Юнит-тест на реальную формулировку Google.
2. **Руками довести два уже загруженных клипа** (НЕ реплеить их задачи!):
   пометить published с известными id + вставить publications + compliance:
   ```
   клип 490-507 → video_id=fJyH911ShP8, url=https://youtu.be/fJyH911ShP8
   клип 554-570 → video_id=ZXO0fMe6hAA, url=https://youtu.be/ZXO0fMe6hAA
   UPDATE clips SET status='published', published_video_id=..., published_url=...
   + INSERT publications (tenant 6e7c1577-..., platform='youtube', status='published')
   + пометить обе DLQ-задачи publishing как SUCCEEDED (или удалить их).
   ```
   Альтернатива: удалить оба видео в YouTube Studio и честно реплеить.
3. Пере-прогнать `vpipe publish --limit N` на оставшиеся approved-клипы,
   убедиться в PUBLISHED + записях, затем **смержить ветку** (паттерн: squash
   в master одним коммитом «Increment 9 — …», автор Andrew, БЕЗ трейлеров —
   см. память `commit-no-claude-attribution`).
4. В README дописать real-run секцию паблишинга (youtube-auth за прокси,
   ручная доставка redirect при логине с другого устройства).

## Секреты/креды (все в gitignore)
- `.secrets/client_secret.json` — Google OAuth Desktop-app (проект «banana»).
- `.secrets/youtube_token.json` — рабочий токен (scope youtube.upload).
  OAuth-приложение в статусе Testing → **refresh token умрёт через 7 дней**;
  юзеру предложено перевести в Production (Audience → Publish app).
- `.env.realrun` — env реального прогона: ffmpeg, whisper_local, NVIDIA LLM
  (base_url + `thinking:false` extra_body), publisher=youtube private.
  NVIDIA-ключ засвечен в чате — юзеру рекомендовано перевыпустить.

## Сеть (КРИТИЧНО для этой машины)
Машина за корпоративным прокси `http://10.24.160.90:3128` (env http(s)_proxy),
**прямого DNS НЕТ вообще** (resolvectl: no name servers). Всё, что уважает
env-прокси (httpx/requests/curl), работает; httplib2 (googleapiclient) требует
`pysocks` (уже в extra и в venv). Любой новый HTTP-клиент проверять на прокси.

## Реальный прогон — рецепт
```
source .env.realrun
.venv/bin/vpipe migrate          # ВСЕГДА после обновления кода (живая БД сама не мигрирует)
scripts/run-local.sh start       # ОДИН процесс run-all (in-memory шина не мультипроцессная)
vpipe ingest "видео.mp4" --title "..."   # полный конвейер до APPROVED
vpipe publish --limit 3          # топ-N по viral_score -> YouTube (квота ~6/день, 1600 юнитов/аплоад)
scripts/run-local.sh stop
```
Артефакты: `storage/local/media/t/<tenant>/renders/<slug>-<id8>/…`
(clean/.sub/.branded.mp4 + .thumb.jpg). Тенант: `6e7c1577-128d-407d-af11-93171e720dfb`.
Реплей DLQ: SQL UPDATE tasks SET status='PENDING' … (просится `vpipe replay` — gap).

## Эмпирические уроки NVIDIA NIM (nemotron-3-nano-omni-30b-a3b-reasoning)
- Структурный вывод через наш OpenAI-адаптер + base_url — стабильно работает.
- Reasoning недетерминирован по длине → `thinking:false` через
  `VPIPE_LLM__OPENAI_EXTRA_BODY='{"chat_template_kwargs":{"thinking":false}}'`.
- Discovery: транскрипт подаётся LLM блоками ≥min_clip_s (`coalesce_segments`) —
  иначе ЛЮБАЯ модель тыкает в 2-6с whisper-строки и всё режется валидатором.
- Модерация (QA): схема reasons-first (категории ДО вердикта) — без неё
  no-think модель аппрувит всё подряд. Вердикт = поле approved, категории = аудит.
- Аудио-вход omni НЕДЕТЕРМИНИРОВАН на этом endpoint → STT на локальном
  faster-whisper (`[whisper]` extra, модель base, CPU int8).

## Тесты/гейты
`439 passed, 13 skipped` (gated: ffmpeg ×5 РЕАЛЬНО гоняются локально,
whisper, openai, docker ×4). `ruff` чисто, `lint-imports` 3 контракта / 0 ignores.
Drift-guard сверяет колонки ORM↔миграции для clips/…/compliance_events/publications
(после инцидента с фантомной updated_at) + regression-тесты «INSERT в
alembic-мигрированную базу» для оживших стабов.

## Роадмап дальше
1. **Закрыть инцидент выше + merge инкремента 9.**
2. Инкремент 10 — аналитика (post-publish метрики; стаб `analytics` ждёт).
3. Каналы+кампании: рекламный баннер = WebM/VP9 с альфой поверх (как лого,
   с таймингом), фоновая музыка (audio-mix + ducking), per-channel профили
   (стили/бренд/расписание), `vpipe upload-asset`, workflow-политика
   partial-join (DEAD-render блокирует downstream соседей — задокументировано).
4. Селфхост LLM (vLLM/Ollama) — уже одна env-переменная (base_url).
5. Ops-gaps: `vpipe replay` для DLQ, quota-учёт в publisher.

## Процесс (как велась работа)
Инкремент = brainstorm (AskUserQuestion по продуктовым решениям) → спека в
`docs/superpowers/specs/` + ЭМПИРИЧЕСКИЕ пре-чеки НА ЖИВЫХ системах до кода →
гейт юзера → TDD-билд → реальный прогон на видео юзера → squash-merge.
Пре-чеки многократно окупались (lavfi-эскейпинг, эмодзи в обложках,
модерационная схема, `-c:a copy` на видео-без-звука). Все коммиты от
Andrew <afgre10@gmail.com> без AI-атрибуции (жёсткое требование юзера).
