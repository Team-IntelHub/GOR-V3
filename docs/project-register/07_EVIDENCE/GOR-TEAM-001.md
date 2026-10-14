# GOR-TEAM-001 — документационно въвеждане

- entry_id: GOR-20261014-TEAM-001-DOCS
- timestamp_iso8601: 2026-10-14T15:37:34+00:00
- Europe/Sofia: 2026-10-14T18:37:34+03:00
- author/tool: OpenAI Codex, coding agent, cloud workspace
- requested_by: собственикът на GOR V3, текущото изрично задание
- repository: euintelhub-lang/GOR-V3
- starting_version_or_commit: fa261908cfcfdf62853f24bf824856b5621f3ec6
- branch: docs/gor-team-001-project-register
- action_type: documentation import / documentation validation
- status: REPORTED; човешко одобрение pending
- independent_reviewer: не е назначен / не е извършен независим преглед
- owner_approval: pending; без merge

## Източник и граници

Полученият файл е TAR.GZ, въпреки споменатото ZIP име в заявката.
SHA256 на предоставения пакет: `484c13d8084d8978beac0c2778f9083e158c90fbf7d5c8c85349012790d0bcc3`.
Всички 18 файла, описани във входния SHA256 манифест, съвпадат с него.
Внесени са само 14-те файла от `project-register/`, с идентични байтове.
Коренните документи от handoff пакета и самият архив не са внесени.
`import_manifest.csv` съхранява техните относителни пътища и входни SHA256.
Тези хешове доказват идентичност на импорта, не достоверност на историческите твърдения.

Историческите `tasks.csv` и `ARCHITECTURE_AND_ROADMAP.md` използват GOR-TEAM-001
за бъдеща инвентаризация на CORE и PostgreSQL baseline. Настоящото задание
`CODEX_TASK_BG.md`, изрично възложено от собственика, ограничава изпълнението до
документационно въвеждане. Старите записи не са пренаписани и бъдещата техническа
инвентаризация не се отчита като завършена.

Решенията, предложенията и историческите одити запазват оригиналните си статуси.
Новата локална проверка покрива само структурата и целостта на документацията.
Няма нов одит на M1/DX, приемане на Verified Core или промяна на release статус.

## Проверено начално състояние

`git status --porcelain=v1 --untracked-files=all`: чисто преди действията.
Началният локален клон е `work`; новият клон е създаден от прясно изтеглен `origin/main`.
`git fetch origin main` и `git ls-remote origin refs/heads/main`: успешни.
`main` съдържа само `.gitignore` и `README.md`; няма код, submodules или workflow-и.
Частният статус е предоставен от собственика; не е независимо потвърден чрез API.

## Промени

- 14 исторически Markdown/CSV файла в `docs/project-register/`, без промени.
- README: добавени работещи относителни връзки към регистъра и този отчет.
- Този нов отчет и `07_EVIDENCE/import_manifest.csv`.
- `.github/scripts/check_project_register.py`: Python standard library проверка.
- `.github/workflows/project-register.yml`: документационен CI, `contents: read`,
  без секрети, checkout с фиксиран commit и без запазване на credentials.

## Проверки и команди

Основна команда: `python3 .github/scripts/check_project_register.py` (Python 3.12.14).
Проверява 14 исторически SHA256, UTF-8 (включително оригинален CSV BOM),
уникални нормализирани пътища, разрешени типове файлове, CSV заглавия/ширини/ключове,
58 компонентни реда и относителните връзки в коренния README.
Негативните проверки се изпълняват върху временни копия извън checkout:
променен исторически файл, липсващ файл, невалиден UTF-8, нарушена CSV ширина,
дублиран път, счупена README връзка и примерен credential pattern трябва да дадат exit 1.
Локален резултат: PASS (exit 0), 16 документа в регистъра, 14/14 исторически
SHA256 съвпадения. Всички 7 негативни сценария дадоха очаквания exit 1.
Това са нови проверки на документацията, не тестове на GOR приложението.

Прегледът за секрети/лични данни използва четене на документите и евристични шаблони;
не е пълен автоматизиран security audit. Не са установени ключове, пароли,
лични контакти или ненужно лични данни в внесените записи.
Имената/хешовете на стари архиви са исторически метаданни, не качени архиви.

## Ограничения и следващи действия

- GitHub API: `gh api repos/euintelhub-lang/GOR-V3` връща Forbidden;
  HTTPS CONNECT към `api.github.com` е отказан от proxy с 403.
  Git transport работи; това не доказва API/write/admin права.
- Branch protection/rulesets, repository visibility и Actions runtime не могат
  да се потвърдят без работещ read-only API достъп. Защитите не са променяни.
- CODEOWNERS не е добавен: липсва потвърден GitHub потребител/екип за тази роля.
- CI workflow е добавен за документацията; успешен hosted Actions run не се предполага.
- Commit SHA се установява след commit чрез `git log -1 --format=%H -- .`;
  този документ не съдържа самореферентен хеш. Точният SHA и push/PR резултатите
  са във финалния отчет и придружаващите patch/bundle артефакти.
- Не са променени код, база данни, секрети, права, main или технически доказателства.
  Няма търговски действия.
- Собственикът трябва да прегледа PR/patch и да реши приемане/сливане;
  технически baseline, PostgreSQL тестове и независимо приемане на CORE остават бъдещи задачи.

## Whitespace проверка

Общият `git diff --cached --check` отчете оригинални Markdown trailing spaces
и CSV CRLF. Те са запазени за байтова идентичност; не са дефект на UTF-8/CSV.
Новите/редактирани файлове се проверяват отделно с `git diff --cached --check --`
за README, `.github/`, този отчет и `import_manifest.csv`.
