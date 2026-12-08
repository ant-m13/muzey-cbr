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
	docker compose up -d --build
}

update_bot() {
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
	status) require_docker; docker compose ps ;;
	logs) require_docker; docker compose logs -f --tail=100 ;;
	down) require_docker; docker compose down ;;
	menu) show_menu ;;
	*) echo "Использование: $0 {menu|start|stop|restart|update|status|logs|down}" >&2; exit 2 ;;
esac
