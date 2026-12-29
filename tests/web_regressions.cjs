/* Run the actual inline scripts with a small DOM/Telegram fixture; no dependencies. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');

function element(tag = 'div') {
  const classes = new Set();
  return {
    tagName: tag, children: [], dataset: {}, value: '', checked: false, hidden: false,
    textContent: '', selectedOptions: [], style: {}, attributes: {}, classList: {
      add(name) { classes.add(name); }, remove(name) { classes.delete(name); }, contains(name) { return classes.has(name); },
    },
    listeners: {},
    append(...items) { this.children.push(...items); },
    replaceChildren(...items) { this.children = items; },
    setAttribute(name, value) { this.attributes[name] = String(value); }, focus() {}, scrollIntoView() {},
    getAttribute(name) { return this.attributes[name] ?? null; },
    getAttributeNames() { return Object.keys(this.attributes); },
    removeAttribute(name) { delete this.attributes[name]; },
    insertBefore(item, before) { this.children.splice(this.children.indexOf(before), 0, item); },
    removeChild(item) { this.children.splice(this.children.indexOf(item), 1); },
    getBoundingClientRect() { return {left: 0, top: 0, width: 960, height: 260}; },
    addEventListener(name, listener) { (this.listeners[name] ??= []).push(listener); },
  };
}

function surface(filename, fetch, search = '', options = {}) {
  const elements = new Map();
  const timers = new Map();
  let timerNow = 0;
  let nextTimerId = 0;
  const scheduleTimer = (callback, delay = 0) => {
    const timerId = ++nextTimerId;
    timers.set(timerId, {callback, due: timerNow + delay});
    return timerId;
  };
  const clearTimer = (timerId) => timers.delete(timerId);
  const globalSetTimeout = options.manualTimers
    ? scheduleTimer
    : (callback) => { callback(); return 1; };
  const windowSetTimeout = options.manualTimers ? scheduleTimer : () => 1;
  const get = (id) => {
    if (!elements.has(id)) elements.set(id, element());
    return elements.get(id);
  };
  const confirmations = [];
  const windowListeners = {};
  const documentListeners = {};
  const ClockDate = options.clockStart === undefined ? Date : class extends Date {
    constructor(...args) { super(...(args.length ? args : [options.clockStart + timerNow])); }
    static now() { return options.clockStart + timerNow; }
  };
  const location = { search, pathname: '/', hash: '', origin: 'https://test.invalid',
    href: 'https://test.invalid/' + search };
  const updateLocation = (value) => {
    const url = new URL(value, location.href);
    location.search = url.search;
    location.pathname = url.pathname;
    location.hash = url.hash;
    location.href = url.href;
  };
  const context = vm.createContext({
    console, URL, URLSearchParams, AbortController, Date: ClockDate,
    setTimeout: globalSetTimeout,
    clearTimeout: clearTimer,
    getComputedStyle: () => ({ getPropertyValue: () => "" }),
    document: { hidden: options.hidden ?? true, getElementById: get, querySelector: get,
      createElement: element, createElementNS: (_namespace, tag) => element(tag),
      addEventListener(name, listener) { (documentListeners[name] ??= []).push(listener); }, title: '' },
    window: { location,
      history: { pushState(_state, _title, url) { updateLocation(url); },
        replaceState(_state, _title, url) { updateLocation(url); } },
      setTimeout: windowSetTimeout, clearTimeout: clearTimer,
      addEventListener(name, listener) { (windowListeners[name] ??= []).push(listener); },
      Telegram: { WebApp: { initData: 'fixture', ready() {}, expand() {},
        enableClosingConfirmation() { confirmations.push(true); },
        disableClosingConfirmation() { confirmations.push(false); } } } },
    fetch,
  });
  const source = fs.readFileSync(path.join(__dirname, '..', 'web', filename), 'utf8');
  const script = [...source.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((match) => match[1]).join('\n');
  vm.runInContext(script, context);
  return { context, elements, confirmations, location, updateLocation,
    emitWindow: (name) => windowListeners[name]?.forEach((listener) => listener()),
    emitDocument: (name) => documentListeners[name]?.forEach((listener) => listener()),
    advanceTimers: (milliseconds) => {
      timerNow += milliseconds;
      while (true) {
        const due = [...timers.entries()].filter(([, timer]) => timer.due <= timerNow)
          .sort((left, right) => left[1].due - right[1].due || left[0] - right[0])[0];
        if (!due) return;
        timers.delete(due[0]);
        due[1].callback();
      }
    },
    run: (code) => vm.runInContext(code, context) };
}

const settle = () => new Promise(setImmediate);
const feedCards = (app) => app.elements.get('feed').children.filter((node) => node.tagName === 'article');
const response = (data, status = 200, headers = {}) => ({ ok: status === 200, status,
  headers: {get: (name) => Object.entries(headers).find(([key]) => key.toLowerCase() === name.toLowerCase())?.[1] ?? null},
  json: async () => data });
const selections = (items) => items.map((key) => key + '|group');
const data = (
  subscriptions,
  version = '1',
  statusLayout = '',
  notificationMode = 'all_changes',
  notifyOnClosed = true,
) => ({
  ok: true, settings_version: version, status_layout: statusLayout,
  availability_notification_mode: notificationMode,
  notify_on_closed_availability: notifyOnClosed,
  subscriptions: selections(subscriptions),
  cities: [{ code: 'test', name: 'Тест' }],
  excursions: ['a', 'b', 'c', 'd', 'e', 'f'].map((key) => ({ key, city_code: 'test', name: key,
    modes: ['group'], target_audience: [], duration: '' })),
});

(async () => {
  const requests = [];
  let resolveReload;
  const replies = [response(data(['a', 'b'], '1', 'vertical')), response({ ok: false, error: 'conflict' }, 409),
    response({ ok: false, error: 'temporarily unavailable' }, 503),
    () => new Promise((resolve) => { resolveReload = resolve; }),
    response(data(['c', 'd', 'e', 'f'], '3', 'table', 'increases_only', false))];
  const settings = surface('settings.html', async (_, request) => {
    requests.push(JSON.parse(request.body));
    assert.ok(replies.length, 'unexpected network call');
    const reply = replies.shift();
    return typeof reply === 'function' ? reply() : reply;
  });
  await settle();
  const closedNotificationControl = settings.elements.get('notify-on-closed-availability');
  assert.equal(closedNotificationControl.checked, true);
  settings.run("selected.delete('a|group'); selected.add('c|group'); updateClosingConfirmation();");
  closedNotificationControl.checked = false;
  closedNotificationControl.listeners.change[0]();
  assert.equal(settings.confirmations.at(-1), true);
  await settings.run('save()');
  assert.equal(settings.elements.get('save-button').disabled, true);
  assert.deepEqual([...settings.run('selected')].sort(), selections(['b', 'c']));
  // Edits after 409 must be read from the live draft, including edits made during reload.
  settings.run("selected.add('e|group')");
  await settings.run('load()');
  assert.deepEqual([...settings.run('selected')].sort(), selections(['b', 'c', 'e']));
  assert.equal(settings.elements.get('save-button').disabled, true);
  const pendingReload = settings.run('load()');
  settings.run("selected.delete('b|group'); selected.add('f|group')");
  const layoutControl = settings.elements.get('status-layout');
  layoutControl.value = 'table';
  layoutControl.listeners.change[0]();
  resolveReload(response(data(['a', 'b', 'd'], '2', 'vertical')));
  await pendingReload;
  assert.deepEqual([...settings.run('selected')].sort(), selections(['c', 'd', 'e', 'f']));
  assert.deepEqual([...settings.run('originalSelected')].sort(), selections(['a', 'b', 'd']));
  assert.equal(settings.run('statusLayout'), 'table');
  assert.equal(layoutControl.value, 'table');
  assert.equal(settings.run('notifyOnClosed'), false);
  assert.equal(closedNotificationControl.checked, false);
  const notificationModeControl = settings.elements.get('availability-notification-mode');
  assert.equal(notificationModeControl.value, 'all_changes');
  notificationModeControl.value = 'increases_only';
  notificationModeControl.listeners.change[0]();
  assert.equal(settings.run('notificationMode'), 'increases_only');
  await settings.run('save()');
  assert.equal(requests.at(-1).settings_version, '2');
  assert.equal(requests.at(-1).status_layout, 'table');
  assert.equal(requests.at(-1).availability_notification_mode, 'increases_only');
  assert.equal(requests.at(-1).notify_on_closed_availability, false);
  assert.equal(notificationModeControl.value, 'increases_only');
  assert.equal(closedNotificationControl.checked, false);
  assert.equal(settings.confirmations.at(-1), false);
  settings.run("excursions.push({key:'paused', modes:[], paused_modes:['group']}); selected.add('paused|group')");
  assert.equal(settings.run("makeSwitch(excursions.at(-1), 'group', 'Группы').disabled"), false);
  settings.run("selected.delete('paused|group')");
  assert.equal(settings.run("makeSwitch(excursions.at(-1), 'group', 'Группы').disabled"), false);
  settings.run(`excursions = [
    {key:'active', city_code:'test', name:'Active', modes:['group'], paused_modes:['individual'], target_audience:[], duration:''},
    {key:'retired', city_code:'test', name:'Retired', modes:[], paused_modes:['group'], target_audience:[], duration:''},
    {key:'other', city_code:'other', name:'Other', modes:['group'], paused_modes:[], target_audience:[], duration:''},
  ]; selected = new Set(['active|group', 'active|individual', 'retired|group', 'other|group']);`);
  const clickPreset = (preset) => settings.elements.get('presets').listeners.click[0](
    {target: {closest: () => ({dataset: {preset}})}});
  clickPreset('all');
  assert.deepEqual([...settings.run('selected')].sort(),
    ['active|group', 'active|individual', 'other|group', 'retired|group']);
  clickPreset('group');
  assert.deepEqual([...settings.run('selected')].sort(),
    ['active|group', 'active|individual', 'other|group', 'retired|group']);
  clickPreset('individual');
  assert.deepEqual([...settings.run('selected')].sort(),
    ['active|individual', 'other|group', 'retired|group']);
  clickPreset('none');
  assert.deepEqual([...settings.run('selected')].sort(), ['other|group']);
  settings.run(`cities = [{code: 'unavailable', name: 'Недоступные экскурсии'}, {code: 'test', name: 'Тест'}];
    citySelect.replaceChildren(...cities.map((city) => {const option = document.createElement('option');
      option.value = city.code; option.textContent = city.name; return option;}));
    citySelect.value = 'unavailable';`);
  let resolveSave;
  replies.push(() => new Promise((resolve) => { resolveSave = resolve; }));
  const pendingSave = settings.run('save()');
  await settle();
  settings.run("selected.add('a|group')");
  resolveSave(response({...data(['other']), cities: [{code: 'test', name: 'Тест'}]}));
  await pendingSave;
  assert.deepEqual([...settings.run('selected')].sort(), ['a|group', 'other|group']);
  assert.equal(settings.elements.get('city-select').value, 'test');
  assert.deepEqual(settings.elements.get('city-select').children.map((option) => option.value), ['test']);
  console.log('PASS Mini App: edits after 409 and during reload, failed reload preserves draft, additions/removals merge, fresh revision, paused removal, native closing confirmation');

  const payload = { cities: [], monitored: true, checked_at: 'fixture',
    coverage: { checked_routes: 1, total_routes: 2, problem_routes: 1, time_range: 'fixture' } };
  const page = surface('index.html', async (url) => {
    assert.ok(url.includes('compact=1'));
    return response(payload);
  }, '?view=available');
  await settle();
  // The actual table body ID is resolved from the inline script, so read its binding.
  const emptyTitle = () => page.elements.get('empty-title').textContent;
  assert.match(emptyTitle(), /пока не подтверждены/);
  page.run('latestData.coverage.problem_routes = 0; latestData.coverage.total_routes = 1; renderAvailablePage(latestData)');
  assert.match(emptyTitle(), /не найдено/);
  page.run('latestData.coverage.checked_routes = 0; renderAvailablePage(latestData)');
  assert.match(emptyTitle(), /пока не подтверждены/);
  page.run("searchInput.value = 'не найдено'; renderAvailablePage(latestData)");
  assert.match(emptyTitle(), /Поиск/);
  assert.equal(page.elements.get('empty-subscribe').hidden, true);
  page.run("searchInput.value = ''");
  console.log('PASS all cities: partial coverage, confirmed no seats, startup, compact request');
  const lastSuccessEpoch = Date.UTC(2026, 11, 12, 7) / 1000;
  const populatedAllData = {monitored: true, coverage: {checked_routes: 2, total_routes: 4,
    problem_routes: 2, last_successful_at: '12.12.2026 10:00 МСК', time_range: 'fixture'},
    cities: [{code: 'test', city_name: 'Нижний Новгород', excursion_count: 3,
      available_excursion_count: 1, availability_state: 'available', suspended: false, excursions: [{
      name: 'Экскурсия с местами', description_url: '/description', target_audience: [], duration: '',
      availability: {
        group: {state: 'available', slots: [{date: '12.12.2026', time: '10:00', seats: 2}],
          booking_url: '/booking', stale: false, last_success_epoch: lastSuccessEpoch},
        individual: {state: 'error', slots: [], stale: false, last_attempt_epoch: lastSuccessEpoch + 3600,
          last_success_epoch: null, last_success_at: '', error: 'Доступность не подтверждена'},
      },
    }]}]};
  page.run(`renderAvailablePage(${JSON.stringify(populatedAllData)})`);
  assert.equal(page.elements.get('city-select').children[1].textContent, 'Нижний Новгород · 3 · +1 с местами');
  assert.match(page.elements.get('monitoring-note').textContent, /проблемных страниц записи — 2/);
  const populatedRow = page.elements.get('rows').children[1];
  const groupLastSuccess = populatedRow.children[1].children[0].children.at(-1).textContent;
  const individualLastSuccess = populatedRow.children[2].children[0].children.at(-1).textContent;
  assert.equal(groupLastSuccess, 'Последняя успешная проверка: 12.12.2026 10:00 МСК');
  assert.equal(individualLastSuccess, 'Успешных проверок ещё не было');
  const errorAfterSuccess = {state: 'error', slots: [], stale: false,
    last_attempt_epoch: lastSuccessEpoch + 3600, last_success_epoch: lastSuccessEpoch,
    last_success_at: '12.12.2026 10:00'};
  const errorCellText = page.run(`availabilityCell(${JSON.stringify(errorAfterSuccess)}).children[0].children.at(-1).textContent`);
  assert.equal(errorCellText, 'Последняя успешная проверка: 12.12.2026 10:00 МСК');
  console.log('PASS coverage notice and per-type Moscow success timestamps');
  assert.equal(page.run(`firstAvailableSession({availability: {
    group: {state: 'available', stale: true, slots: [{date: '01.01.2026', time: '09:00'}]},
    individual: {state: 'available', slots: [{date: '02.01.2027', time: '11:00'}]}
  }})`), '202701021100');
  assert.equal(page.run(`compareAvailableExcursions(
    {name: 'Б', availability: {group: {state: 'available', slots: [{date: '31.12.2026', time: '10:00'}]}}},
    {name: 'А', availability: {group: {state: 'available', slots: [{date: '01.01.2027', time: '09:00'}]}}}
  ) < 0`), true);
  for (const [state, label] of [['pending', 'Ожидает проверки'], ['unknown', 'Доступность не подтверждена'],
      ['error', 'Доступность не подтверждена'], ['none', 'Мест нет'], ['no_route', 'Нет страницы записи'],
      ['unmonitored', 'Пока без мониторинга']]) {
    const text = page.run(`availabilityCell({state: ${JSON.stringify(state)}, slots: [], stale: false})
      .children[0].children[0].textContent`);
    assert.equal(text, label);
  }
  for (const [result, label] of [
    [{state: 'pending', slots: [], stale: false, last_attempt_epoch: null, last_success_at: ''}, 'Ожидает проверки'],
    [{state: 'error', slots: [], stale: false, last_attempt_epoch: 1, last_success_epoch: null, error: 'Ошибка запроса'}, 'Доступность не подтверждена'],
    [{state: 'unknown', slots: [], stale: false, last_attempt_epoch: 1, last_success_epoch: null, error: 'Формат не распознан'}, 'Доступность не подтверждена'],
    [{state: 'error', slots: [], stale: true, last_attempt_epoch: 2, last_success_at: '01.01.2099'}, 'Данные устарели'],
  ]) {
    const text = page.run(`availabilityCell(${JSON.stringify(result)}).children[0].children[0].textContent`);
    assert.equal(text, label);
  }
  console.log('PASS city states: pending, unknown, network error, confirmed no seats, missing URL, suspended');
  page.run(`rows.replaceChildren(); appendExcursionRow({name: 'Тест', description_url: '/test',
    target_audience: [], availability: {group: {state: 'none'}, individual: {state: 'none'}}});`);
  assert.equal(page.run('rows.children[0].children[1].colSpan'), 2);
  assert.equal(page.run('rows.children[0].children[1].children[0].textContent'), 'Свободных мест нет');
  assert.equal(page.run(`combinedLastSuccessLabel(${lastSuccessEpoch}, ${lastSuccessEpoch + 30})`),
    'Проверено 12.12.2026 10:00 МСК');
  assert.equal(page.run(`combinedLastSuccessLabel(${lastSuccessEpoch}, ${lastSuccessEpoch + 60})`),
    'Группы — 12.12.2026 10:00 МСК · Индивидуально — 12.12.2026 10:01 МСК');

  const navigationRequests = [];
  const cityPayload = (code) => ({
    cities: [{code: 'city-a', name: 'Город city-a'}, {code: 'city-b', name: 'Город city-b'}],
    city_code: code, city_name: `Город ${code}`, monitored: true, suspended: false,
    coverage: {last_successful_at: '12.12.2026 10:00 МСК', checked_routes: 1, total_routes: 1,
      problem_routes: 0, time_range: 'fixture'},
    excursions: [{name: `Маршрут ${code}`, description_url: '/description', target_audience: [], duration: '',
      availability: {group: {state: 'none', slots: [], stale: false},
        individual: {state: 'none', slots: [], stale: false}}}],
  });
  const allCitiesPayload = {monitored: true, coverage: {last_successful_at: '12.12.2026 10:00 МСК',
    checked_routes: 1, total_routes: 1, problem_routes: 0, time_range: 'fixture'},
    cities: [{code: 'city-a', city_name: 'Город city-a', suspended: false, excursions: []},
      {code: 'city-b', city_name: 'Город city-b', suspended: false, excursions: []}]};
  const navigationPage = surface('index.html', async (url) => {
    navigationRequests.push(url);
    return response(url.includes('all=1') ? allCitiesPayload
      : cityPayload(new URL(url, 'https://test.invalid').searchParams.get('branch')));
  }, '?branch=city-a');
  await settle();
  assert.equal(new URL(navigationRequests.at(-1), 'https://test.invalid').searchParams.get('branch'), 'city-a');
  assert.equal(navigationPage.elements.get('previous-city').disabled, true);
  assert.equal(navigationPage.elements.get('next-city').disabled, false);
  navigationPage.elements.get('city-select').value = 'city-b';
  navigationPage.elements.get('city-select').listeners.change[0]();
  await settle();
  assert.equal(new URL(navigationRequests.at(-1), 'https://test.invalid').searchParams.get('branch'), 'city-b');
  assert.equal(navigationPage.elements.get('previous-city').disabled, false);
  assert.equal(navigationPage.elements.get('next-city').disabled, true);
  navigationPage.updateLocation('/?branch=city-a');
  navigationPage.emitWindow('popstate');
  await settle();
  assert.equal(new URL(navigationRequests.at(-1), 'https://test.invalid').searchParams.get('branch'), 'city-a');
  assert.equal(navigationPage.elements.get('city-select').value, 'city-a');
  assert.equal(navigationPage.elements.get('topline-label').textContent, 'Музей Банка России · Город city-a');
  assert.equal(navigationPage.context.document.title, 'Экскурсии · Город city-a · Неофициальный мониторинг');
  assert.equal(navigationPage.elements.get('rows').children[0].children[0].children[0].textContent, 'Маршрут city-a');
  navigationPage.updateLocation('/?view=available&branch=city-a');
  navigationPage.emitWindow('popstate');
  await settle();
  assert.ok(navigationRequests.at(-1).includes('all=1'));
  assert.equal(navigationPage.elements.get('city-select').disabled, false);
  assert.equal(navigationPage.elements.get('.city-selector').hidden, false);
  navigationPage.updateLocation('/?view=available&branch=city-b');
  navigationPage.emitWindow('popstate');
  await settle();
  assert.equal(navigationPage.elements.get('city-select').value, '');
  navigationPage.updateLocation('/?branch=city-b');
  navigationPage.emitWindow('popstate');
  await settle();
  assert.equal(new URL(navigationRequests.at(-1), 'https://test.invalid').searchParams.get('branch'), 'city-b');
  assert.equal(navigationPage.elements.get('city-select').disabled, false);
  assert.equal(navigationPage.elements.get('topline-label').textContent, 'Музей Банка России · Город city-b');
  console.log('PASS city navigation: URL, API, selector, title and rows follow back/forward in both modes');

  const defaultRequests = [];
  const defaultPage = surface('index.html', async (url) => {
    defaultRequests.push(url);
    return response(url.includes('all=1') ? allCitiesPayload : cityPayload('city-b'));
  });
  await settle();
  assert.ok(defaultRequests[0].includes('all=1'));
  defaultPage.elements.get('city-select').value = 'city-b';
  defaultPage.elements.get('city-select').listeners.change[0]();
  await settle();
  assert.equal(new URL(defaultRequests.at(-1), 'https://test.invalid').searchParams.get('branch'), 'city-b');
  assert.equal(defaultPage.location.search, '?branch=city-b');

  const citySortFixture = {...cityPayload('city-a'), excursions: [
    {name: 'Яблоко', availability: {group: {state: 'none'}, individual: {state: 'none'}}},
    {name: 'Поздняя', availability: {group: {state: 'available', slots: [{date: '20.12.2026', time: '10:00'}]}, individual: {state: 'none'}}},
    {name: 'Арбуз', availability: {group: {state: 'none'}, individual: {state: 'none'}}},
    {name: 'Ранняя', availability: {group: {state: 'none'}, individual: {state: 'available', slots: [{date: '18.12.2026', time: '12:00'}]}}},
  ].map((item) => ({...item, description_url: '/description', target_audience: [], duration: ''}))};
  navigationPage.run(`renderCityPage(${JSON.stringify(citySortFixture)})`);
  assert.deepEqual(navigationPage.elements.get('rows').children.map((row) => row.children[0].children[0].textContent),
    ['Ранняя', 'Поздняя', 'Арбуз', 'Яблоко']);
  assert.equal(navigationPage.elements.get('city-subscribe').hidden, true);
  navigationPage.run(`renderCityPage(${JSON.stringify(cityPayload('city-a'))})`);
  assert.equal(navigationPage.elements.get('city-subscribe').hidden, false);
  assert.equal(navigationPage.elements.get('city-availability-message').textContent, 'Свободных мест нет');
  const incompleteCity = cityPayload('city-a');
  incompleteCity.coverage.problem_routes = 1;
  navigationPage.run(`renderCityPage(${JSON.stringify(incompleteCity)})`);
  assert.equal(navigationPage.elements.get('city-availability-message').textContent, 'Свободные места пока не подтверждены');

  let resolveSlowCity;
  let resolveSlowAllCities;
  let cityBRequests = 0;
  let allCitiesRequests = 0;
  const guardedSearchPage = surface('index.html', async (url) => {
    const requestUrl = new URL(url, 'https://test.invalid');
    if (requestUrl.searchParams.get('all') === '1') {
      allCitiesRequests += 1;
      if (allCitiesRequests === 1) return new Promise((resolve) => { resolveSlowAllCities = resolve; });
      return response(allCitiesPayload);
    }
    const code = requestUrl.searchParams.get('branch');
    if (code === 'city-b') {
      cityBRequests += 1;
      if (cityBRequests === 1) return new Promise((resolve) => { resolveSlowCity = resolve; });
      if (cityBRequests === 2) return response({error: 'temporary failure'}, 503);
      return response(cityPayload('city-b'));
    }
    return response(cityPayload('city-a'));
  }, '?branch=city-a');
  const searchInput = guardedSearchPage.elements.get('search-input');
  const renderedRowText = () => {
    const cell = guardedSearchPage.elements.get('rows').children[0]?.children[0];
    return cell?.textContent || cell?.children?.[0]?.textContent;
  };
  await settle();
  guardedSearchPage.elements.get('city-select').value = 'city-b';
  guardedSearchPage.elements.get('city-select').listeners.change[0]();
  for (const id of ['previous-city', 'next-city']) {
    assert.equal(guardedSearchPage.elements.get(id).hidden, false, 'navigation arrows keep their places while loading');
    assert.equal(guardedSearchPage.elements.get(id).disabled, true);
  }
  searchInput.value = 'неподходящий запрос';
  assert.doesNotThrow(() => searchInput.listeners.input[0]());
  assert.equal(renderedRowText(), 'Загружаем данные…');
  assert.equal(guardedSearchPage.elements.get('rows').children.some((row) =>
    row.children[0].children?.some((child) => child.href)), false);
  searchInput.value = '';
  guardedSearchPage.updateLocation('/?branch=city-a');
  guardedSearchPage.emitWindow('popstate');
  await settle();
  resolveSlowCity(response(cityPayload('city-b')));
  await settle();
  assert.equal(guardedSearchPage.elements.get('topline-label').textContent, 'Музей Банка России · Город city-a');
  assert.equal(renderedRowText(), 'Маршрут city-a');
  guardedSearchPage.updateLocation('/?view=available&branch=city-a');
  guardedSearchPage.emitWindow('popstate');
  assert.doesNotThrow(() => searchInput.listeners.input[0]());
  resolveSlowAllCities(response({error: 'temporary failure'}, 503));
  await settle();
  assert.doesNotThrow(() => searchInput.listeners.input[0]());
  await guardedSearchPage.elements.get('refresh').listeners.click[0]();
  assert.equal(guardedSearchPage.elements.get('page-title').textContent, 'Свободные места на экскурсии');
  searchInput.value = '';
  guardedSearchPage.updateLocation('/?branch=city-b');
  guardedSearchPage.emitWindow('popstate');
  await settle();
  assert.doesNotThrow(() => searchInput.listeners.input[0]());
  await guardedSearchPage.elements.get('refresh').listeners.click[0]();
  assert.equal(guardedSearchPage.elements.get('topline-label').textContent, 'Музей Банка России · Город city-b');
  assert.equal(renderedRowText(), 'Маршрут city-b');
  console.log('PASS search: ignores mismatched data during slow, late, failed and retried requests');

  let statusAttempt = 0;
  const retryPage = surface('index.html', async () => ++statusAttempt === 2
    ? response({}, 503) : response(allCitiesPayload), '?view=available');
  await settle();
  await retryPage.run('loadStatus()');
  assert.equal(retryPage.elements.get('error').classList.contains('show'), true);
  assert.match(retryPage.elements.get('error-message').textContent, /последние полученные данные/);
  await retryPage.elements.get('retry-status').listeners.click[0]();
  assert.equal(retryPage.elements.get('error').classList.contains('show'), false);
  console.log('PASS status retry: last snapshot is labelled and warning clears after recovery');

  const chartRequests = [];
  let chartFailure = false, chartSlow = false, resolveSlowChart;
  const seriesPayload = {start: 1700000000, end: 1700604800, days: 7, retention_days: 90,
    total_routes: 2, events_count: 2, compressed: false, points: [
      {at: 1700000000, seats: null, sessions: null, known_routes: 0},
      {at: 1700200000, seats: 8, sessions: 2, known_routes: 1},
      {at: 1700604800, seats: 3, sessions: 1, known_routes: 2},
    ]};
  const chartCityPayload = cityPayload('city-a');
  chartCityPayload.excursions[0].key = 'catalog:city-a:route';
  const chartPage = surface('index.html', async (url) => {
    const request = new URL(url, 'https://test.invalid');
    if (request.pathname !== '/api/availability-series') return response(chartCityPayload);
    chartRequests.push(request);
    if (chartSlow) {
      chartSlow = false;
      return new Promise((resolve) => { resolveSlowChart = resolve; });
    }
    if (chartFailure) { chartFailure = false; return response({}, 503); }
    return response(JSON.parse(JSON.stringify(seriesPayload)));
  }, '?branch=city-a');
  await settle();
  const panel = chartPage.elements.get('availability-chart');
  assert.equal(panel.hidden, false);
  assert.equal(chartPage.elements.get('chart-metric').value, 'seats');
  panel.open = true;
  panel.listeners.toggle[0]();
  await settle();
  assert.equal(chartRequests.length, 1);
  assert.equal(chartRequests[0].searchParams.get('mode'), 'individual');
  assert.equal(chartPage.elements.get('chart-plot').hidden, false);
  assert.match(chartPage.elements.get('chart-status').textContent, /история неполная/);
  assert.equal(chartPage.elements.get('chart-canvas').children[0].tagName, 'svg');
  const plot = chartPage.elements.get('chart-plot');
  const tooltip = chartPage.elements.get('chart-tooltip');
  assert.equal(tooltip.hidden, true, 'tooltip stays hidden until interaction');
  plot.listeners.pointermove[0]({clientX: 42, pointerType: 'mouse'});
  assert.equal(tooltip.hidden, false);
  assert.equal(chartPage.elements.get('chart-tooltip-value').textContent, 'Нет данных');
  assert.equal(chartPage.run('chartDot.attributes.visibility'), 'hidden', 'unknown values are not plotted as zero');
  // Between observations the tooltip must show the previous step, not the next value.
  const hoveredAt = 1700400000;
  const hoverX = 42 + (hoveredAt - seriesPayload.start) / (seriesPayload.end - seriesPayload.start) * (960 - 60);
  plot.listeners.pointermove[0]({clientX: hoverX, pointerType: 'mouse'});
  assert.equal(chartPage.elements.get('chart-tooltip-value').textContent, '8 мест');
  assert.equal(chartPage.elements.get('chart-tooltip-date').textContent, chartPage.run(`chartDate(${hoveredAt}) + ' МСК'`));
  assert.equal(chartPage.elements.get('chart-tooltip-coverage').hidden, false);
  assert.match(chartPage.elements.get('chart-tooltip-coverage').textContent, /1 из 2/);
  assert.equal(chartPage.run('chartDot.attributes.visibility'), 'visible');
  const originalSvg = chartPage.elements.get('chart-canvas').children[0];
  const originalPaths = originalSvg.children.filter((node) => node.tagName === 'path');
  const originalPath = originalPaths[0].attributes.d;
  const originalDate = chartPage.elements.get('chart-tooltip-date').textContent;
  chartSlow = true;
  const slowRefresh = chartPage.elements.get('refresh').listeners.click[0]();
  await settle();
  assert.equal(plot.hidden, false, 'the graph stays visible while refreshed data is pending');
  assert.equal(tooltip.hidden, false, 'refresh keeps the inspected value visible');
  assert.equal(chartPage.elements.get('chart-latest').hidden, false);
  assert.equal(chartPage.elements.get('chart-canvas').children[0], originalSvg);
  resolveSlowChart(response(JSON.parse(JSON.stringify(seriesPayload))));
  await slowRefresh;
  assert.equal(chartPage.elements.get('chart-canvas').children[0], originalSvg);
  assert.deepEqual(originalSvg.children.filter((node) => node.tagName === 'path'), originalPaths);
  assert.equal(chartPage.elements.get('chart-tooltip-date').textContent, originalDate);
  const shiftedSeries = {...seriesPayload, start: seriesPayload.start + 30, end: seriesPayload.end + 30,
    points: seriesPayload.points.map((point, index) => ({...point,
      at: point.at + (index === 0 || index === seriesPayload.points.length - 1 ? 30 : 0)}))};
  chartSlow = true;
  const shiftedRefresh = chartPage.elements.get('refresh').listeners.click[0]();
  await settle();
  resolveSlowChart(response(shiftedSeries));
  await shiftedRefresh;
  assert.equal(chartPage.elements.get('chart-canvas').children[0], originalSvg, 'rolling time bounds update the existing SVG');
  assert.equal(originalSvg.children.filter((node) => node.tagName === 'path')[0], originalPaths[0]);
  assert.notEqual(originalPaths[0].attributes.d, originalPath, 'time coordinates still advance');
  assert.equal(chartPage.elements.get('chart-tooltip-date').textContent, originalDate);
  const changedSeries = {...shiftedSeries, points: shiftedSeries.points.map((point, index) =>
    index === shiftedSeries.points.length - 1 ? {...point, seats: 6} : point)};
  chartSlow = true;
  const changedRefresh = chartPage.elements.get('refresh').listeners.click[0]();
  await settle();
  resolveSlowChart(response(changedSeries));
  await changedRefresh;
  assert.equal(chartPage.elements.get('chart-canvas').children[0], originalSvg, 'new seat counts update in place');
  assert.equal(chartPage.elements.get('chart-latest-value').textContent, '6 мест');
  assert.equal(tooltip.hidden, false);
  assert.equal(chartPage.elements.get('chart-tooltip-value').textContent, '8 мест');
  chartFailure = true;
  await chartPage.elements.get('refresh').listeners.click[0]();
  assert.equal(plot.hidden, false, 'a failed refresh preserves the displayed graph');
  assert.equal(chartPage.elements.get('chart-canvas').children[0], originalSvg);
  assert.equal(chartPage.elements.get('chart-latest-value').textContent, '6 мест');
  assert.match(chartPage.elements.get('chart-status').textContent, /Показаны последние полученные данные/);
  await chartPage.elements.get('chart-retry').listeners.click[0]();
  assert.equal(chartPage.elements.get('chart-retry').hidden, true);
  assert.doesNotMatch(chartPage.elements.get('chart-status').textContent, /Не удалось/);
  assert.equal(chartPage.elements.get('chart-canvas').children[0], originalSvg);
  console.log('PASS chart refresh: pending, unchanged, rolling bounds, changed counts and errors preserve the graph and tooltip');
  plot.listeners.pointerleave[0]({pointerType: 'mouse'});
  assert.equal(tooltip.hidden, true);
  plot.listeners.focus[0]();
  assert.equal(tooltip.hidden, false);
  plot.listeners.keydown[0]({key: 'End', preventDefault() {}});
  assert.equal(chartPage.elements.get('chart-tooltip-value').textContent, '3 места');
  assert.equal(chartPage.elements.get('chart-tooltip-coverage').hidden, true);
  plot.listeners.keydown[0]({key: 'ArrowLeft', preventDefault() {}});
  assert.equal(chartPage.elements.get('chart-tooltip-value').textContent, '8 мест');
  plot.listeners.keydown[0]({key: 'Escape'});
  assert.equal(tooltip.hidden, true);
  plot.listeners.pointerdown[0]({clientX: hoverX, pointerType: 'touch'});
  plot.listeners.pointerleave[0]({pointerType: 'touch'});
  assert.equal(tooltip.hidden, false, 'a tap leaves the value readable on touchscreens');
  assert.ok(parseFloat(tooltip.style.left) >= 10);
  const requestsBeforeMetric = chartRequests.length;
  chartPage.elements.get('chart-metric').value = 'sessions';
  chartPage.elements.get('chart-metric').listeners.change[0]();
  assert.equal(chartRequests.length, requestsBeforeMetric, 'metric changes reuse the existing series');
  assert.equal(tooltip.hidden, true, 'changing the metric clears the previous tooltip');
  plot.listeners.pointermove[0]({clientX: hoverX, pointerType: 'mouse'});
  assert.equal(chartPage.elements.get('chart-tooltip-value').textContent, '2 сеанса');
  chartPage.run('chartData = {...chartData, points: chartData.points.map((point, index) => index === chartData.points.length - 1 ? {...point, sessions: 0} : point)}; drawChart()');
  plot.listeners.keydown[0]({key: 'End', preventDefault() {}});
  assert.equal(chartPage.elements.get('chart-tooltip-value').textContent, '0 сеансов');
  assert.equal(chartPage.run('chartDot.attributes.visibility'), 'visible', 'zero is a known value');
  const excursionButton = chartPage.elements.get('rows').children[0].children[0].children.find((node) => node.className === 'chart-button');
  excursionButton.listeners.click[0]();
  await settle();
  assert.equal(chartRequests.at(-1).searchParams.get('excursion'), 'catalog:city-a:route');
  assert.equal(new URLSearchParams(chartPage.location.search).get('chart'), 'catalog:city-a:route');
  assert.equal(chartPage.elements.get('chart-metric').value, 'seats');
  chartPage.elements.get('chart-excursion').value = '';
  chartPage.elements.get('chart-excursion').listeners.change[0]();
  await settle();
  assert.equal(chartPage.elements.get('chart-metric').value, 'seats');
  chartPage.elements.get('chart-days').value = '90';
  await chartPage.elements.get('chart-days').listeners.change[0]();
  assert.equal(chartRequests.at(-1).searchParams.get('days'), '90');
  chartFailure = true;
  chartPage.elements.get('chart-mode').value = 'group';
  await chartPage.elements.get('chart-mode').listeners.change[0]();
  assert.equal(chartPage.elements.get('chart-plot').hidden, true);
  assert.equal(chartPage.elements.get('chart-retry').hidden, false);
  await chartPage.elements.get('chart-retry').listeners.click[0]();
  assert.equal(chartPage.elements.get('chart-retry').hidden, true);
  chartSlow = true;
  chartPage.elements.get('chart-days').value = '60';
  const slowChartLoad = chartPage.elements.get('chart-days').listeners.change[0]();
  chartPage.updateLocation('/?view=available');
  chartPage.emitWindow('popstate');
  await settle();
  resolveSlowChart(response({}, 429, {'Retry-After': '60'}));
  await slowChartLoad;
  assert.equal(panel.hidden, true, 'late chart responses cannot restore a previous city');
  assert.equal(chartPage.run('rateLimitUntil'), 0, 'a superseded 429 cannot start a cooldown');
  chartPage.run(`chartData = ${JSON.stringify({...seriesPayload, points: [{at: 1700000000, seats: null, sessions: null, known_routes: 0}]})}; drawChart()`);
  assert.match(chartPage.elements.get('chart-status').textContent, /пока нет данных/);
  chartPage.run('chartData.total_routes = 0; drawChart()');
  assert.match(chartPage.elements.get('chart-status').textContent, /нет отслеживаемых страниц/);
  console.log('PASS availability chart: city/excursion, hover values, touch, keyboard, metrics, 90 days, missing history, retry and late responses');

  const rateClock = Date.UTC(2026, 11, 29, 12);
  const rateOptions = {manualTimers: true, clockStart: rateClock, hidden: false};
  let limitedStatusCalls = 0;
  const limitedStatus = surface('index.html', async () => ++limitedStatusCalls === 2
    ? response({}, 429, {'Retry-After': '5'}) : response(allCitiesPayload), '?view=available', rateOptions);
  await settle();
  const savedRow = limitedStatus.elements.get('rows').children[0];
  await limitedStatus.elements.get('refresh').listeners.click[0]();
  assert.equal(limitedStatus.elements.get('rate-limit').hidden, false);
  assert.match(limitedStatus.elements.get('rate-limit-countdown').textContent, /5 с/);
  assert.match(limitedStatus.elements.get('rate-limit-message').textContent, /последние загруженные данные/);
  assert.equal(limitedStatus.elements.get('rows').children[0], savedRow);
  assert.equal(limitedStatus.elements.get('error').classList.contains('show'), false);
  for (const id of ['refresh', 'retry-status', 'chart-retry']) assert.equal(limitedStatus.elements.get(id).disabled, true);
  await limitedStatus.elements.get('refresh').listeners.click[0]();
  await limitedStatus.elements.get('retry-status').listeners.click[0]();
  assert.equal(limitedStatusCalls, 2, 'manual retries cannot bypass the cooldown');
  limitedStatus.advanceTimers(1000);
  assert.match(limitedStatus.elements.get('rate-limit-countdown').textContent, /4 с/);
  limitedStatus.advanceTimers(3999);
  assert.equal(limitedStatusCalls, 2);
  limitedStatus.advanceTimers(1);
  await settle();
  assert.equal(limitedStatusCalls, 3, 'one automatic retry happens at the deadline');
  assert.equal(limitedStatus.elements.get('rate-limit').hidden, true);
  assert.equal(limitedStatus.elements.get('refresh').disabled, false);

  let firstLoadCalls = 0;
  const limitedFirstLoad = surface('index.html', async () => {
    firstLoadCalls += 1;
    if (firstLoadCalls === 1) return response({}, 429);
    if (firstLoadCalls === 2) return response({}, 429, {'retry-after': '2'});
    return response(allCitiesPayload);
  }, '?view=available', rateOptions);
  await settle();
  assert.match(limitedFirstLoad.elements.get('rate-limit-countdown').textContent, /30 с/);
  assert.match(limitedFirstLoad.elements.get('rate-limit-message').textContent, /пока не загружены/);
  assert.equal(limitedFirstLoad.elements.get('error').classList.contains('show'), false);
  limitedFirstLoad.advanceTimers(30000);
  await settle();
  assert.equal(firstLoadCalls, 2);
  assert.match(limitedFirstLoad.elements.get('rate-limit-countdown').textContent, /2 с/);
  assert.equal(limitedFirstLoad.elements.get('refresh').disabled, true);
  limitedFirstLoad.advanceTimers(1999);
  assert.equal(firstLoadCalls, 2);
  limitedFirstLoad.advanceTimers(1);
  await settle();
  assert.equal(firstLoadCalls, 3);
  assert.equal(limitedFirstLoad.elements.get('rate-limit').hidden, true);
  for (const header of ['invalid', '-1', '1.5', '9'.repeat(400)]) {
    assert.equal(limitedFirstLoad.run(`retryAfterDelay({headers: {get: () => ${JSON.stringify(header)}}})`), 30000);
  }
  assert.equal(limitedFirstLoad.run('retryAfterDelay({headers: {get: () => "0"}})'), 1000);

  let hiddenCalls = 0;
  const limitedHidden = surface('index.html', async () => {
    hiddenCalls += 1;
    if (hiddenCalls > 1) return response(allCitiesPayload);
    return {...response({}, 429, {'Retry-After': new Date(rateClock + 4000).toUTCString()}),
      json: async () => { throw new Error('429 HTML must not be parsed as JSON'); }};
  }, '?view=available', rateOptions);
  await settle();
  assert.match(limitedHidden.elements.get('rate-limit-countdown').textContent, /4 с/);
  limitedHidden.run('document.hidden = true');
  limitedHidden.emitDocument('visibilitychange');
  limitedHidden.advanceTimers(4000);
  await settle();
  assert.equal(hiddenCalls, 1, 'hidden tabs wait for visibility before retrying');
  assert.match(limitedHidden.elements.get('rate-limit-countdown').textContent, /вернётесь/);
  limitedHidden.run('document.hidden = false');
  limitedHidden.emitDocument('visibilitychange');
  limitedHidden.emitDocument('visibilitychange');
  await settle();
  assert.equal(hiddenCalls, 2);
  assert.equal(limitedHidden.elements.get('rate-limit').hidden, true);

  let limitedChartCalls = 0, chartStatusCalls = 0;
  const limitedChartUrls = [];
  const limitedChart = surface('index.html', async (url) => {
    if (new URL(url, 'https://test.invalid').pathname === '/api/availability-series') {
      limitedChartCalls += 1;
      limitedChartUrls.push(new URL(url, 'https://test.invalid'));
      return limitedChartCalls === 2 || limitedChartCalls === 4 ? response({}, 429, {'Retry-After': '3'})
        : response(JSON.parse(JSON.stringify(seriesPayload)));
    }
    chartStatusCalls += 1;
    return response(chartCityPayload);
  }, '?branch=city-a', rateOptions);
  await settle();
  limitedChart.elements.get('availability-chart').open = true;
  limitedChart.elements.get('availability-chart').listeners.toggle[0]();
  await settle();
  const savedLimitedSvg = limitedChart.elements.get('chart-canvas').children[0];
  await limitedChart.elements.get('refresh').listeners.click[0]();
  assert.equal(limitedChart.elements.get('rate-limit').hidden, false);
  assert.equal(limitedChart.elements.get('chart-plot').hidden, false);
  assert.equal(limitedChart.elements.get('chart-canvas').children[0], savedLimitedSvg);
  assert.equal(limitedChart.elements.get('chart-retry').disabled, true);
  await limitedChart.elements.get('chart-retry').listeners.click[0]();
  await limitedChart.run('loadStatus()');
  assert.equal(limitedChartCalls, 2);
  assert.equal(chartStatusCalls, 2);
  limitedChart.advanceTimers(3000);
  await settle();
  assert.equal(limitedChartCalls, 3);
  assert.equal(chartStatusCalls, 3);
  assert.equal(limitedChart.elements.get('rate-limit').hidden, true);
  assert.equal(limitedChart.elements.get('chart-canvas').children[0], savedLimitedSvg);
  assert.equal(limitedChart.elements.get('refresh').disabled, false);
  await limitedChart.elements.get('refresh').listeners.click[0]();
  assert.equal(limitedChartCalls, 4);
  limitedChart.elements.get('chart-days').value = '90';
  await limitedChart.elements.get('chart-days').listeners.change[0]();
  limitedChart.elements.get('chart-mode').value = 'group';
  await limitedChart.elements.get('chart-mode').listeners.change[0]();
  assert.equal(limitedChartCalls, 4, 'filter changes are queued without sending requests');
  assert.equal(limitedChart.elements.get('chart-plot').hidden, true, 'old data is not relabelled with new filters');
  limitedChart.advanceTimers(3000);
  await settle();
  assert.equal(limitedChartCalls, 5);
  assert.equal(chartStatusCalls, 5);
  assert.equal(limitedChartUrls.at(-1).searchParams.get('days'), '90');
  assert.equal(limitedChartUrls.at(-1).searchParams.get('mode'), 'group');
  assert.equal(limitedChart.elements.get('chart-plot').hidden, false);

  let queuedCalls = 0;
  const limitedNavigation = surface('index.html', async (url) => {
    queuedCalls += 1;
    if (queuedCalls === 2) return response({}, 429, {'Retry-After': '2'});
    const city = new URL(url, 'https://test.invalid').searchParams.get('branch');
    return response(cityPayload(city));
  }, '?branch=city-a', rateOptions);
  await settle();
  await limitedNavigation.elements.get('refresh').listeners.click[0]();
  limitedNavigation.elements.get('city-select').value = 'city-b';
  limitedNavigation.elements.get('city-select').listeners.change[0]();
  await settle();
  assert.equal(queuedCalls, 2);
  assert.match(limitedNavigation.elements.get('rows').children[0].children[0].textContent, /после паузы/);
  limitedNavigation.advanceTimers(2000);
  await settle();
  assert.equal(queuedCalls, 3);
  assert.equal(limitedNavigation.elements.get('topline-label').textContent, 'Музей Банка России · Город city-b');
  console.log('PASS HTTP 429: countdown, seconds/date/default Retry-After, saved data, shared cooldown, repeated limits, visibility and queued city');

  const changesPage = fs.readFileSync(path.join(__dirname, '..', 'web', 'changes.html'), 'utf8');
  const changesScripts = [...changesPage.matchAll(/<script>([\s\S]*?)<\/script>/g)];
  assert.equal(changesScripts.length, 1);
  assert.doesNotThrow(() => new vm.Script(changesScripts[0][1]));
  assert.ok(changesPage.includes('fetch(`/api/changes?${params.toString()}`'));
  assert.ok(changesPage.includes('@media (max-width: 720px)'));
  assert.ok(changesPage.includes('grid-template-columns: repeat(auto-fill, minmax(min(100%, 350px), 1fr))'));
  const indexPage = fs.readFileSync(path.join(__dirname, '..', 'web', 'index.html'), 'utf8');
  const pageWidthRule = /\.page\s*\{\s*width:[^;]+;/g;
  assert.deepEqual(changesPage.match(pageWidthRule), indexPage.match(pageWidthRule));
  assert.ok(changesPage.includes('scrollbar-gutter: stable'));
  assert.ok(indexPage.includes('scrollbar-gutter: stable'));
  assert.ok(!changesPage.includes('id="city-filter"'));
  const changesRequests = [];
  const session = (time, seats) => ({date: '01.02.2027', time, seats});
  const primaryCity = {city_code: 'nizhniy-novgorod', city_name: 'Нижний Новгород',
    city_tag: '#Нижний_Новгород', excursion_name: 'Тестовая экскурсия', description_url: '',
    booking_url: 'https://museum.cbr.ru/test-booking/'};
  const similarCity = {city_code: 'nizhniy-novgorod-region', city_name: 'Нижний Новгородский',
    city_tag: '#Нижний_Новгородский', excursion_name: 'Тестовая экскурсия', description_url: ''};
  const historyEvent = (eventId, associations = [primaryCity]) => ({ event_id: eventId, detected_at: '2026-01-01T10:00:00Z',
    record_type: 'change', mode: 'group', previous_state: 'none', new_state: 'available',
    previous_slots: [], new_slots: [], associations });
  const sessionEvents = [
    {...historyEvent('history-6'), record_type: 'initial', previous_state: null,
      previous_slots: null, new_slots: [session('10:00', 3)], associations: [primaryCity, similarCity]},
    {...historyEvent('history-5'), mode: 'individual', previous_state: 'available', new_state: 'available',
      previous_slots: [session('10:00', 3), session('11:00', 2)], new_slots: [session('10:00', 3), session('12:00', 3)]},
    {...historyEvent('history-4'), previous_state: 'available', new_state: 'available',
      previous_slots: [session('10:00', 2)], new_slots: [session('10:00', 4)]},
    {...historyEvent('history-3'), previous_state: 'available', new_state: 'none',
      previous_slots: [session('10:00', 3), session('11:00', 2)], new_slots: []},
  ];
  const historyPayload = { events: sessionEvents, offset: 0, next_offset: 4, has_more: true,
    next_cursor: {detected_at: '2026-01-01T10:00:00Z', event_id: 'history-3'} };
  const changesApp = surface('changes.html', async (url) => {
    changesRequests.push(url);
    if (new URL(url, 'https://test.invalid').searchParams.has('cursor_event_id')) {
      return response({events: [historyEvent('history-2'), historyEvent('history-1')], offset: 0, next_offset: null,
        has_more: false, next_cursor: null});
    }
    return response(historyPayload);
  });
  const nodeText = (node) => {
    const values = [];
    const visit = (item) => {
      if (item.textContent) values.push(item.textContent);
      for (const child of item.children || []) visit(child);
    };
    visit(node);
    return values.join('\n');
  };
  await settle();
  assert.equal(changesRequests.length, 1);
  assert.equal(new URL(changesRequests[0], 'https://test.invalid').searchParams.get('offset'), '0');
  const firstCardText = nodeText(feedCards(changesApp)[0]);
  const firstHeader = feedCards(changesApp)[0].children[0];
  assert.equal(firstHeader.children.length, 1);
  assert.deepEqual(firstHeader.children[0].children.map((node) => node.className), ['date', 'mode']);
  assert.equal(firstHeader.children[0].children[1].textContent, '👥 Групповая запись');
  assert.doesNotMatch(firstCardText, /Первое обнаружение|Изменение доступности/);
  const partialRemovalText = nodeText(feedCards(changesApp)[1]);
  const seatChangeText = nodeText(feedCards(changesApp)[2]);
  const fullClosureText = nodeText(feedCards(changesApp)[3]);
  assert.ok(firstCardText.includes('01.02.2027 · 10:00 · мест: 3'));
  assert.ok(partialRemovalText.includes('01.02.2027 · 12:00 · +3 места'));
  assert.ok(partialRemovalText.includes('01.02.2027 · 11:00 · мест нет (было 2)'));
  assert.ok(!partialRemovalText.includes('10:00'));
  assert.ok(seatChangeText.includes('01.02.2027 · 10:00 · мест: 2 → 4'));
  assert.ok(fullClosureText.includes('01.02.2027 · 10:00 · мест нет (было 3)'));
  assert.ok(fullClosureText.includes('01.02.2027 · 11:00 · мест нет (было 2)'));
  const cards = feedCards(changesApp);
  const sessionItems = (card) => card.children[1].children[2].children[1].children;
  assert.equal(sessionItems(cards[0])[0].className, 'session-item');
  assert.equal(sessionItems(cards[0])[0].children[0].href, primaryCity.booking_url);
  assert.equal(sessionItems(cards[1])[0].className, 'session-item session-added');
  assert.equal(sessionItems(cards[1])[0].children[0].href, primaryCity.booking_url);
  assert.equal(sessionItems(cards[1])[1].className, 'session-item session-removed');
  assert.equal(sessionItems(cards[1])[1].children[0].href, undefined);
  assert.match(changesPage, /\.relation \{[^}]*flex-direction: column/);
  console.log('PASS history cards: initial sessions, partial removals, seat counts and full closure');
  changesApp.elements.get('load-more').listeners.click[0]();
  await settle();
  const cursorRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(cursorRequest.get('cursor_detected_at'), '2026-01-01T10:00:00Z');
  assert.equal(cursorRequest.get('cursor_event_id'), 'history-3');
  assert.equal(feedCards(changesApp).length, 6);
  assert.equal(changesApp.elements.get('feed').children.filter((node) => node.className === 'day-heading').length, 1);
  const cityTag = feedCards(changesApp)[0].children[1].children[0].children[0].children[0];
  assert.equal(cityTag.textContent, '#Нижний_Новгород');
  cityTag.listeners.click[0]();
  await settle();
  assert.equal(changesApp.elements.get('search-filter').value, '');
  let filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.get('city'), 'nizhniy-novgorod');
  assert.equal(filteredRequest.has('q'), false);
  assert.equal(filteredRequest.get('offset'), '0');
  assert.equal(changesApp.elements.get('active-filters').children[0].textContent, 'Город: #Нижний_Новгород ×');
  const similarCityTag = feedCards(changesApp)[0].children[1].children[0].children[1].children[0];
  assert.equal(similarCityTag.textContent, '#Нижний_Новгородский');
  similarCityTag.listeners.click[0]();
  await settle();
  filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.get('city'), 'nizhniy-novgorod-region');
  assert.equal(filteredRequest.has('q'), false);
  const searchFilter = changesApp.elements.get('search-filter');
  searchFilter.value = 'экскурсия';
  searchFilter.listeners.input[0]();
  await settle();
  filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.get('city'), 'nizhniy-novgorod-region');
  assert.equal(filteredRequest.get('q'), 'экскурсия');
  assert.equal(filteredRequest.has('mode'), false);

  let modeTag = feedCards(changesApp)[0].children[0].children[0].children[1];
  modeTag.listeners.click[0]();
  await settle();
  filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.get('city'), 'nizhniy-novgorod-region');
  assert.equal(filteredRequest.get('mode'), 'group');
  assert.equal(filteredRequest.get('q'), 'экскурсия');
  assert.equal(changesApp.elements.get('active-filters').children.length, 2);

  modeTag = feedCards(changesApp)[1].children[0].children[0].children[1];
  modeTag.listeners.click[0]();
  await settle();
  filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.get('mode'), 'individual');
  assert.equal(filteredRequest.get('city'), 'nizhniy-novgorod-region');
  assert.equal(filteredRequest.get('q'), 'экскурсия');

  let activeFilters = changesApp.elements.get('active-filters');
  activeFilters.children[0].listeners.click[0]();
  await settle();
  filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.has('city'), false);
  assert.equal(filteredRequest.get('mode'), 'individual');
  assert.equal(filteredRequest.get('q'), 'экскурсия');

  activeFilters = changesApp.elements.get('active-filters');
  activeFilters.children[0].listeners.click[0]();
  await settle();
  filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.has('mode'), false);
  assert.equal(filteredRequest.get('q'), 'экскурсия');

  searchFilter.value = '';
  searchFilter.listeners.input[0]();
  await settle();
  filteredRequest = new URL(changesRequests.at(-1), 'https://test.invalid').searchParams;
  assert.equal(filteredRequest.has('q'), false);
  assert.equal(filteredRequest.has('city'), false);
  assert.equal(filteredRequest.has('mode'), false);
  console.log('PASS changes page: cursor paging, free search, city and mode filter chips');

  const dayEvent = (id, detected_at) => ({...historyEvent(id), detected_at});
  const dayApp = surface('changes.html', async (url) => {
    const params = new URL(url, 'https://test.invalid').searchParams;
    if (params.has('q')) return response({events: [dayEvent('filtered', '2026-12-14T20:59:00Z')], has_more: false});
    if (params.has('cursor_event_id')) return response({events: [
      dayEvent('same-day', '2026-12-14T21:00:00Z'), dayEvent('previous-day', '2026-12-14T20:59:00Z')
    ], has_more: false});
    return response({events: [dayEvent('first', '2026-12-14T21:30:00Z')], has_more: true,
      next_cursor: {detected_at: '2026-12-14T21:30:00Z', event_id: 'first'}});
  });
  await settle();
  const dayFeed = dayApp.elements.get('feed');
  const headings = () => dayFeed.children.filter((node) => node.className === 'day-heading');
  assert.equal(headings()[0].children[0].dateTime, '2026-12-15');
  assert.match(headings()[0].children[0].textContent, /15 декабря 2026, вторник/);
  assert.match(nodeText(feedCards(dayApp)[0]), /15 дек\. 2026 г\., 00:30/);
  dayApp.elements.get('load-more').listeners.click[0]();
  await settle();
  assert.deepEqual(dayFeed.children.map((node) => node.className),
    ['day-heading', 'event', 'event', 'day-heading', 'event']);
  assert.equal(headings()[1].children[0].dateTime, '2026-12-14');
  const daySearch = dayApp.elements.get('search-filter');
  daySearch.value = 'фильтр';
  daySearch.listeners.input[0]();
  await settle();
  assert.equal(headings().length, 1);
  assert.equal(headings()[0].children[0].dateTime, '2026-12-14');
  console.log('PASS history days: Moscow midnight, pagination, full card dates and filtered headings');

  const timedRequests = [];
  let rejectOldFilter;
  const timedChangesApp = surface('changes.html', (url, options) => {
    timedRequests.push({url, options});
    const query = new URL(url, 'https://test.invalid').searchParams.get('q');
    if (timedRequests.length === 1) return Promise.resolve(response(historyPayload));
    if (query === 'первый') {
      return new Promise((_resolve, reject) => { rejectOldFilter = reject; });
    }
    if (query === 'тайм-аут') {
      return new Promise((resolve, reject) => {
        options.signal.addEventListener('abort', () => {
          const error = new Error('aborted');
          error.name = 'AbortError';
          reject(error);
        }, {once: true});
      });
    }
    return Promise.resolve(response({...historyPayload, events: [historyEvent('filtered')], has_more: false,
      next_offset: null, next_cursor: null}));
  }, '', {manualTimers: true});
  await settle();
  const timedSearch = timedChangesApp.elements.get('search-filter');
  const timedMore = timedChangesApp.elements.get('load-more');
  timedSearch.value = 'первый';
  timedSearch.listeners.input[0]();
  assert.equal(timedMore.disabled, true);
  assert.equal(timedMore.hidden, true);
  timedMore.listeners.click[0]();
  assert.equal(timedRequests.length, 1);
  timedChangesApp.advanceTimers(249);
  await settle();
  assert.equal(timedRequests.length, 1);
  timedChangesApp.advanceTimers(1);
  await settle();
  assert.equal(timedRequests.length, 2);
  let requestParams = new URL(timedRequests.at(-1).url, 'https://test.invalid').searchParams;
  assert.equal(requestParams.get('q'), 'первый');
  assert.equal(requestParams.has('cursor_event_id'), false);
  assert.equal(requestParams.get('offset'), '0');
  timedSearch.value = 'второй';
  timedSearch.listeners.input[0]();
  assert.equal(timedRequests[1].options.signal.aborted, true);
  timedChangesApp.advanceTimers(250);
  await settle();
  assert.equal(timedRequests.length, 3);
  assert.equal(timedChangesApp.elements.get('load-error').classList.contains('show'), false);
  const lateError = new Error('late failure');
  rejectOldFilter(lateError);
  await settle();
  assert.equal(timedChangesApp.elements.get('load-error').classList.contains('show'), false);
  assert.doesNotMatch(nodeText(feedCards(timedChangesApp)[0]), /Изменение доступности/);
  timedSearch.value = 'тайм-аут';
  timedSearch.listeners.input[0]();
  timedChangesApp.advanceTimers(250);
  await settle();
  timedChangesApp.advanceTimers(15000);
  await settle();
  assert.match(timedChangesApp.elements.get('error-message').textContent, /15 секунд/);
  assert.equal(timedMore.hidden, true);
  timedChangesApp.elements.get('retry-load').listeners.click[0]();
  await settle();
  assert.equal(timedRequests.length, 5);
  assert.equal(timedChangesApp.elements.get('load-error').classList.contains('show'), false);
  console.log('PASS history search: immediate cursor reset, debounce, late errors, timeout and retry');
})().catch((error) => { console.error(error); process.exitCode = 1; });
