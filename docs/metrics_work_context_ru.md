# Рабочий контекст ветки `feature/metrics`

Служебная заметка для продолжения работы над метриками. Пользовательская
документация по метрикам — [metrics.md](metrics.md).

## Состояние на 2026-12-24

- Ветка `feature/metrics`, HEAD `1896fe5`, впереди `main` (`8ab2e44`) на 14
  коммитов, не запушена. Рабочее дерево на `main` — для другой задачи.
- Коммиты поверх `main`:
  - `447c979` — merge `main` в `feature/metrics` (#71 и #72);
  - `51637cb` — метрики полями-членами вместо базовых классов;
  - `b90f6f7` — отчёт планирования в конце колбэка, `execute.open_file` на
    настоящем открытии файла;
  - `1896fe5` — `docs/metrics.md` и ссылки из `docs/functions.md`, `README.md`.
- `stash@{0}` (база `d098095`) содержит ту же правку, что `b90f6f7`; он
  избыточен, но не удалён.
- Проверено на `b90f6f7`: `make release` чистый; C++ 66 кейсов / 206334 assert;
  `[graphar_profile]` 16 кейсов, 12 прогонов подряд; SQL 14 файлов; оба
  standalone-теста; в CLI при 4 потоках все 8 функций отдают точки оператору и
  в query-метрики.
- Удалена настройка `graphar_time_logging` (`ScopedTimer` тоже); теперь
  `SET graphar_time_logging = true` — ошибка.

## Архитектура

- Каталог точек: `GRAPHAR_TIMED_POINTS` в `include/utils/profile_metrics.hpp`
  (40 точек, одна строка на точку; из него генерируются enum, ключи и
  регистрация метрик). Отчёт и регистрация — в
  `src/functions/table/profiler_metrics.cpp`.
- Запись — свободные скоупы, пишут в thread-local цель
  `GraphArTimings::Current()`, объект функции не передаётся:
  - `GraphArStageScope` — выполнение (`init`, `init_local`, `execute`);
  - `GraphArPlanStageScope` — `bind`, `cardinality`, `statistics`: по окончании
    колбэка сразу отправляет точки в query-метрики (bind prepared statement'а
    относится к `PREPARE`). В раскрутке стека (`uncaught_exceptions() > 0`)
    отчёт пропускается: `two_hop` при ошибке (NULL vid) уже уничтожил bind data;
  - `GraphArInitScope` — сканы, чей global state работает в конструкторе;
  - `GraphArTimingScope` / `GraphArLibraryScope` / `GraphArLibraryCall` —
    блоки внутри ридеров и вызовы библиотеки GraphAr;
  - `GraphArQueryTimer` — `ATTACH` и каталог.
- Хранение — поле `GraphArTimings timings` (атомарные счётчики, сумма по
  потокам), базовых классов нет (`functions/function_base.hpp` удалён):
  - bind data (`mutable`, колбэки получают const bind data): `ReadBindData`
    (и hop-наследники), `DegreeBindData`, `ShortestPathBindData`;
  - global state: `GraphScanLayout` (одно поле на `read_vertices`, `read_edges`
    и три hop-функции), `DegreeScanState`, `ShortestPathGlobalState`,
    `GraphArVersionData`.
- Отчёт — `GraphArReportTimings(input, bind, run)`, каждая функция явно вызывает
  его из своего `get_metrics`. Сканерные функции используют
  `GraphScanLocal::GetScanMetrics<BindData, Global>` (сначала метрики ридеров,
  потом тайминги) и `HopScanGlobal::SetCommonParameters<BindData>`.
- Куда попадает: `extra_info` оператора скана (`<key>` в секундах и
  `<key>_count`) и query-level метрики `graphar.<key>` / `graphar.<key>_count`
  (зарегистрированы через `ExtensionLoader::RegisterMetric`, видны в
  `duckdb_available_metrics()`). Вне сканов: `graphar.attach`,
  `graphar.load_tables`, `graphar.catalog`.
- Время: `duckdb::TimePoint`, никакого `std::chrono` (кроме таймаута в
  `partition_scan_queue.hpp`).

## Привязка точек после #71 и #72

- Нативный Parquet-ридер (по умолчанию): данные и CSR-оффсеты читает DuckDB
  (`NativeParquetFile`/`NativeParquetCursor`); count-файлы — DuckDB FS для
  Parquet-отношений, иначе GraphAr; метаданные графа и не-Parquet оффсеты —
  GraphAr. С `graphar_internal_reader_type='arrow'` всё идёт через GraphAr.
- CSR-оффсеты нативно: `reader.open_offsets` (`NativeCsrOffsetChunk::OpenFile`)
  и `reader.fetch_offsets` (`EnsureRow`); `reader.read_offsets` — только путь
  через библиотеку.
- `counts.read_file` — одна точка на открытие и чтение count-файла
  (`ReadCountFile`, `src/utils/type_info.cpp`); отдельного замера открытия
  нет. В `library.total` входит только на Arrow-бэкенде. Создание файловой
  системы — `reader.open_file_system`, вне `counts.read_file`.
- `execute.open_file` стоит в `GraphScanLayout::OpenParquet` — настоящее
  открытие файла, где бы оно ни случилось (pruning, разбиение, проба границы
  батча, чтение). `execute.read_chunk` включает создание курсора, поэтому на
  Arrow нет ни `execute.open_file`, ни `reader.fetch`.
- `execute.acquire_task` охватывает и корневую/счётную фазу hop-сканера.
  `bind.parse_statistics` — в статическом `ReadBindData::LoadStatistics`.
- `degree` взят из `main` и размечен заново: ридеры создаются лениво в
  `Execute`, поэтому `init.create_readers` лежит внутри `stage.execute`.
  Его `get_metrics`: сначала сброс метрик оффсетов из #71, затем
  `GraphArReportTimings`.
- 2026-12-24, в конце работы, пользователь спросил про замер открытия count
  файлов: замеряются вместе с чтением одной точкой. Предложение разделить на две
  точки сделано, не запрошено.

## Проверенные факты DuckDB v2.0.1

- `get_metrics` — единственный хук метрик оператора для table function
  (вызывается на поток при завершении источника, `OperatorProfiler::FinishSource`,
  в том числе после LIMIT).
- Числовые метрики оператора суммируются по потокам, но `extra_info` — от
  последнего сбросившего потока.
- Профайлер стартует в `CreatePreparedStatementInternal`, поэтому bind входит в
  statement.
- `GatheredMetrics` появляется только после `QueryProfiler::Initialize` (в
  конструкторе Executor): профили `ATTACH`/`PREPARE` есть только с
  `SET profiling_coverage='ALL'`.
- `tracked_metrics` фильтрует только на финализации; сбор идёт всегда, пока
  включено профилирование.
- Text-рендерер печатает только `extra_info` оператора; query-level
  `graphar.*` — в JSON (верхний ключ `"graphar"` рядом с `optimizer`/`planner`,
  вложенно по точкам) и через `QueryProfiler::GetFinalizedProfileUnderLock`.
- Вне терминала CLI пишет профиль JSON в stderr.

## Ограничения и возможные следующие шаги

- Точки выполнения попадают в отчёт только через `get_metrics`: скан, чей
  pipeline не запускался, их теряет.
- `extra_info` при гонке потоков может быть чуть более ранним снимком, чем
  query-level метрика.
- На Arrow-бэкенде DuckDB не видит I/O (`io.total_bytes_read` = 0), только
  `graphar.*`.
- Каждая таблица attached-графа хранит ~3.3 КБ пустых таймингов в bind data.
- Ветка не запушена и PR не открыт; удалённый бранч всё ещё
  `origin/feat/benchmark-metrics`.
- `stash@{0}` можно удалить.

## Как читать и тестировать

- `CCACHE_DIR="$TMPDIR/ccache" make release` (стандартная сборка).
- `.tmp/metrics-review/profile.py "<sql>" [префиксы ключей]` (не в git,
  `THREADS=n`) печатает ненулевые точки из свежего CLI.
- Тесты: `test/cpp/table_functions/test_profile_metrics.cpp`, 16 кейсов,
  `unittest_graphar "[graphar_profile]"`.
- Подводные камни тестов: `count(*)` без фильтра не читает файлы данных (нужен
  `WHERE id >= 0`); `UNION ALL` двух одинаковых сканов сворачивается в один;
  `DETACH` каталога GraphAr по умолчанию требует `USE memory`; проверять
  соотношения точек, а не значения; `library.total` сравнивать с библиотечными
  вызовами этапа, а не со всем этапом (`init.bfs` включает не-библиотечную
  работу).
