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
- **master** = `4d72ddc` («Content quality — …», итерация ниже; до неё
  `f770865` LICENSE ← `1836b84` спека инкремента 9). Инкременты 0–8 смержены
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

## ✅ ИНЦИДЕНТ ЗАКРЫТ (2026-07-09): thumbnail-403 после успешного аплоада
Было: оба видео УЖЕ ЗАГРУЖЕНЫ (`fJyH911ShP8` — клип 490-507,
`ZXO0fMe6hAA` — клип 554-570, privacy=private), но `thumbnails.set` упал с 403
«The authenticated user doesn't have permissions to upload and set custom
video thumbnails» (неверифицированный аккаунт), маркеры refusal ждали слова
«verified» → не распознали → терминал → DLQ ПОСЛЕ потраченной квоты; клипы
остались `approved`, реплей = дубликаты.

Закрыто (коммит «fix(publishing): post-upload invariant…»):
1. **Адаптер**: маркеры refusal переписаны на any-of с реальной формулировкой
   Google (`doesn't/does not have permission`, `verified`, `forbidden`).
2. **Воркер — post-upload инвариант**: после успешного upload ВЕСЬ блок
   превью (download + set) под catch-all → любая ошибка = warning
   `publishing.thumbnail_failed`, клип всё равно доходит до PUBLISHED с
   publications/compliance-историей. Регрессионные тесты на точную
   формулировку инцидента на обоих уровнях.
3. **Ручное закрытие в local.db** (БЕЗ реплея): оба клипа → `published`
   с реальными video_id/url, вставлены строки `publications`
   (published_at = времена реальных аплоадов), обе DLQ-задачи → SUCCEEDED
   с пометкой «hand-finished» в last_error. DEAD=0.

## Итерация «качество контента» (2026-07-09, master `4d72ddc`)
Три замечания юзера по реальному прогону починены и эмпирически доказаны
пробами на живом NIM + полным ре-раном (свежая БД `local-cq.db`: 4/4 клипа
APPROVED, все 60с, Shopify-блок [516.1-554.1] полностью исключён, мета в
3-м лице с кредитом):
1. **Длина/контекст**: `min_clip_s` 15→25 (config+rules), размер промпт-блока
   ОТВЯЗАН от минимума (`_BLOCK_S=12`) — спан обязан склеить 2-4
   последовательных блока в одну историю (hook→payoff). Раньше модель лениво
   брала ОДИН блок = 15-20с обрывки по границам фраз whisper.
2. **Реклама — три слоя**: SPONSOR-FIRST схема discovery (`sponsor_spans`
   декларируются ДО кандидатов), детерминированный CTA-детектор
   `detect_sponsor_spans` (произнесённый домен называет бренд → окно
   расширяется на соседние упоминания бренда; найденные окна подставляются в
   промпт), `validate_candidates` дропает пересечения; в QA новая категория
   `violations_sponsored_ad`, АВТОРИТЕТНАЯ в combine_verdict (проба: модель
   ЦИТИРУЕТ рекламу дословно и всё равно ставит approved=true).
   Урок: prompt-only запрет модель игнорирует; выделенный ad-scan вызов нашёл
   рекламу лишь в 1/2 прогонов — надёжен только детерминированный слой.
3. **Мета**: рамка «клипы-канал куратора», 3-е лицо enforced, запрет
   копировать оригинальный тайтл, детерминированная кредит-строка
   `Clip from: "<название>"` в normalize_metadata (внутри лимита описания).
Фейковые canned-спаны теперь [0,30)/[30,60); пины обновлены по всем юнит/e2e.

### ✅ Финальная публикация выполнена (2026-07-09, по «го» юзера)
`vpipe publish --limit 4` из `local-cq.db`: **4/4 PUBLISHED** (private) —
`Ll5tfc_w11g` [0-60], `Gi9NWxmBato` [139-199], `3OdKXHERIz8` [277-337],
`NyRpNoRpn4A` [414-474]. Post-upload инвариант подтверждён в бою: на всех
четырёх thumbnails.set вернул 403 (аккаунт не верифицирован) → warning
`publishing.thumbnail_refused` (новые маркеры распознали формулировку
Google), клипы дошли до PUBLISHED, publications записаны, DLQ пуст.
Старые approved-клипы в `local.db` НЕ публиковать — короткие/рекламные
из прошлой итерации. Инкремент 9 закрыт полностью.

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

## Роадмап дальше (порядок утверждён юзером 2026-07-10)
1. **Инкремент 10 — постобработка рендера + музыка**:
   (а) отзеркалить видео (hflip, анти-Content-ID) — ДО прожига сабов, иначе
   текст зеркальный; (б) high-resolution фильтр (резкость/контраст);
   (в) фоновая музыка: юзер кладёт несколько no-copyright файлов (без
   проверки), микс под речь. Продуктовые решения — см. brainstorm.
2. **Инкремент 11 — шедулер публикаций**: автономный, постоянно готовит
   нарезку и публикует по расписанию (~6 видео/день под квоту 10k);
   интересуется только «залит ли клип» + расписанием; ошибки API:
   квота исчерпана → отложить на N; фундамент — publications-таблица
   и идемпотентный publish:{clip_id}.
3. **Инкремент 12 — Telegram-бот**: события мониторинга в чат (видео
   загружено, страйк, квота кончилась, DLQ), статистика по видео по
   кнопке.
4. **Инкремент 13 — мульти-платформенные аплоадеры**: Publisher-порт уже
   абстрактный; новые адаптеры (TikTok/Reels/...), у шедулера — своё
   расписание на платформу.
5. Дальше: аналитика (post-publish метрики; стаб `analytics` ждёт),
   рекламный баннер (WebM/VP9 с альфой), per-channel профили,
   `vpipe upload-asset`, селфхост LLM (одна env base_url),
   ops-gaps (`vpipe replay` для DLQ, quota-учёт).

## Процесс (как велась работа)
Инкремент = brainstorm (AskUserQuestion по продуктовым решениям) → спека в
`docs/superpowers/specs/` + ЭМПИРИЧЕСКИЕ пре-чеки НА ЖИВЫХ системах до кода →
гейт юзера → TDD-билд → реальный прогон на видео юзера → squash-merge.
Пре-чеки многократно окупались (lavfi-эскейпинг, эмодзи в обложках,
модерационная схема, `-c:a copy` на видео-без-звука). Все коммиты от
Andrew <afgre10@gmail.com> без AI-атрибуции (жёсткое требование юзера).
