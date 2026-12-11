#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GIT_BRANCH="${GIT_BRANCH:-main}"
cd "$ROOT_DIR"

require_docker() {
	if ! command -v docker >/dev/null 2>&1; then
		echo "Docker не найден. Установите Docker Engine и Docker Compose plugin." >&2
		exit 1
	fi
	if ! docker compose version >/dev/null 2>&1; then
		echo "Docker Compose plugin не найден." >&2
		exit 1
	fi
}

require_env() {
	if [[ ! -f .env ]]; then
		echo "Не найден .env. Скопируйте .env.example в .env и задайте токен и ID администратора." >&2
		exit 1
	fi
}

start_bot() {
	require_docker
	require_env
	if ! docker compose up -d --build --wait --wait-timeout "${DEPLOY_WAIT_SECONDS:-180}"; then
		echo "Контейнер не достиг готовности. Диагностика:" >&2
		docker compose ps -a >&2 || true
		docker compose logs --tail=100 bot >&2 || true
		container_id="$(docker compose ps -q bot)"
		if [[ -n "$container_id" ]]; then
			docker inspect --format '{{json .State.Health}}' "$container_id" >&2 || true
		fi
		return 1
	fi
}

backup_bot() {
	require_docker
	require_env
	local backup_path
	# Standard-library code also works in the previous release before migration.
	backup_path="$(docker compose exec -T bot python -c '
import pathlib, sqlite3, datetime
source = pathlib.Path("/data/bot.sqlite3")
if not source.is_file():
    raise SystemExit("SQLite не найдена; перед первым импортом сохраните state.json отдельно.")
target = source.parent / "backups" / ("bot-" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + ".sqlite3")
target.parent.mkdir(exist_ok=True)
with sqlite3.connect(source) as src, sqlite3.connect(target) as dst:
    src.backup(dst)
    if dst.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
        raise SystemExit("Ошибка integrity_check резервной копии")
print(target)
')"
	if [[ -z "$backup_path" ]]; then
		echo "Не удалось получить путь к резервной копии SQLite." >&2
		return 1
	fi
	if [[ -z "${1:-}" ]]; then
		printf '%s\n' "$backup_path"
		return
	fi
	local destination_dir="$1"
	mkdir -p -- "$destination_dir"
	destination_dir="$(cd -- "$destination_dir" && pwd -P)"
	docker compose cp "bot:$backup_path" "$destination_dir/"
	printf 'Резервная копия сохранена: %s/%s\n' "${destination_dir%/}" "${backup_path##*/}"
}

check_site() {
	require_docker
	require_env
	docker compose exec -T bot python -c '
import json, os, urllib.error, urllib.request
port = int(os.environ.get("STATUS_WEB_PORT", "8080"))
request = urllib.request.Request(f"http://127.0.0.1:{port}/internal/check", data=b"", method="POST")
try:
    with urllib.request.urlopen(request, timeout=10) as response:
        result = json.load(response)
except urllib.error.HTTPError as error:
    with error:
        detail = error.read().decode("utf-8", errors="replace")
    raise SystemExit(f"Не удалось запустить проверку: HTTP {error.code}: {detail}")
except (urllib.error.URLError, TimeoutError) as error:
    raise SystemExit(f"Не удалось обратиться к работающему боту: {error}")
print(result["message"])
'
}

update_bot() {
	require_docker
	require_env
	if ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
		echo "Папка проекта не является Git-репозиторием." >&2
		exit 1
	fi
	git pull --ff-only origin "$GIT_BRANCH"
	start_bot
}

show_menu() {
	while true; do
		printf '\nУправление ботом «Экскурсии ЦБР НН»\n'
		printf '1. Запустить / собрать контейнер\n'
		printf '2. Остановить бота\n'
		printf '3. Перезапустить контейнер\n'
		printf '4. Обновить из Git и пересобрать\n'
		printf '5. Показать состояние\n'
		printf '6. Смотреть журналы\n'
		printf '7. Остановить и удалить контейнер\n'
		printf '8. Проверить сайт сейчас\n'
		printf '9. Создать резервную копию SQLite\n'
		printf '0. Выход\n'
		read -r -p 'Выберите действие: ' choice
		case "$choice" in
			1) start_bot ;;
			2) require_docker; docker compose stop ;;
			3) require_docker; docker compose restart ;;
			4) update_bot ;;
			5) require_docker; docker compose ps ;;
			6) require_docker; docker compose logs -f --tail=100 ;;
			7) require_docker; docker compose down ;;
			8) check_site ;;
			9)
				read -r -p 'Каталог на VPS (пусто — оставить в Docker volume): ' backup_dir
				backup_bot "$backup_dir"
				;;
			0) exit 0 ;;
			*) echo "Неизвестный пункт меню." ;;
		esac
	done
}

case "${1:-menu}" in
	start) start_bot ;;
	stop) require_docker; docker compose stop ;;
	restart) require_docker; docker compose restart ;;
	update) update_bot ;;
	backup)
		if (($# > 2)); then
			echo "Использование: $0 backup [каталог-на-VPS]" >&2
			exit 2
		fi
		backup_bot "${2:-}"
		;;
	check) check_site ;;
	status) require_docker; docker compose ps ;;
	logs) require_docker; docker compose logs -f --tail=100 ;;
	down) require_docker; docker compose down ;;
	menu) show_menu ;;
	*) echo "Использование: $0 {menu|start|stop|restart|update|backup [каталог-на-VPS]|check|status|logs|down}" >&2; exit 2 ;;
esac
