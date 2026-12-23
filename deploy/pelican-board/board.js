(() => {
  'use strict';

  const $ = id => document.getElementById(id);
  const number = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 2 });
  const zone = { timeZone: 'Asia/Shanghai', hourCycle: 'h23' };
  const shortTime = new Intl.DateTimeFormat('zh-CN', { ...zone, month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' });
  const fullTime = new Intl.DateTimeFormat('zh-CN', { ...zone, year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit' });
  const checks = [
    { id: 'pelican', name: '鹈鹕骑车', icon: 'M5 15h14M5 15v4h14v-4M7 13l3-4 3 3 2-2 2 3M15 6h.01M5 4h14v11H5z' },
    { id: 'tile', name: '瓷砖测试', icon: 'M3 3h8v8H3zM13 3h8v5h-8zM13 10h8v11h-8zM3 13h8v8H3z' },
    { id: 'candy', name: '糖果测试', icon: 'm3 12 5-2-1 5-4-3Zm13-3 1-5 4 3-5 2Zm-8 1 6-3 3 6-6 3-3-6Z' }
  ];
  const statusLabels = {
    reference: '参考·正常', pass: '通过', fail: '未通过', error: '请求失败', running: '进行中', pending: '无结果'
  };
  const quizChecks = new Set(['tile', 'candy']);
  const visualChecks = checks.filter(check => !quizChecks.has(check.id));
  const state = {
    board: null, boardSignature: '', boardRequest: 0, loading: false, group: null, selection: null,
    previews: new Map(), admin: null, adminRequest: 0, adminBusy: false, modelRequest: 0,
    modelLoading: false, modelList: [], deleteGroup: null, selectedDetail: null
  };
  const maxStrip = 60;
  const maxThumbs = 3;
  const visualCards = new Map();

  function initEmbeddedView() {
    const parent = window.parent;
    const origin = window.location.origin;
    if (parent === window || new URLSearchParams(window.location.search).get('embedded') !== '1') return;
    try {
      if (parent.location.origin !== origin) return;
    } catch {
      return;
    }

    document.documentElement.classList.add('is-embedded');
    $('intro-meta').append($('admin-link'));
    $('admin-keys-link').target = '_top';

    const main = $('main');
    let reportedHeight = 0;
    function reportHeight() {
      const height = Math.ceil(main.getBoundingClientRect().height);
      if (height <= 0 || height === reportedHeight) return;
      reportedHeight = height;
      parent.postMessage({ type: 'sub2api:pelican-height', height }, origin);
    }
    if (typeof ResizeObserver === 'function') new ResizeObserver(reportHeight).observe(main);
    reportHeight();
  }

  function element(tag, classes, value) {
    const node = document.createElement(tag);
    if (classes) node.className = classes;
    if (value !== undefined) node.textContent = value;
    return node;
  }

  function button(classes, value) {
    const node = element('button', classes, value);
    node.type = 'button';
    return node;
  }

  function icon(path) {
    const node = document.createElementNS(svgNs, 'svg');
    node.setAttribute('class', 'check-icon');
    node.setAttribute('viewBox', '0 0 24 24');
    node.setAttribute('fill', 'none');
    node.setAttribute('stroke', 'currentColor');
    node.setAttribute('stroke-width', '1.6');
    node.setAttribute('stroke-linecap', 'round');
    node.setAttribute('stroke-linejoin', 'round');
    node.setAttribute('aria-hidden', 'true');
    const shape = document.createElementNS(svgNs, 'path');
    shape.setAttribute('d', path);
    node.append(shape);
    return node;
  }

  function token() {
    try { return localStorage.getItem('auth_token'); } catch { return null; }
  }

  class ApiError extends Error {
    constructor(message, status = 0) {
      super(message);
      this.status = status;
    }
  }

  async function api(path, { method = 'GET', body, admin = false } = {}) {
    const headers = { Accept: 'application/json' };
    if (admin) {
      const value = token();
      if (!value) throw new ApiError('管理员会话已结束。', 401);
      headers.Authorization = `Bearer ${value}`;
    }
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    let response;
    try {
      response = await fetch(`/pelican-test/api${path}`, {
        method, headers, body: body === undefined ? undefined : JSON.stringify(body),
        credentials: admin ? 'same-origin' : 'omit', cache: 'no-store', mode: 'same-origin',
        redirect: 'error', signal: AbortSignal.timeout(25000)
      });
    } catch {
      throw new ApiError('连接失败，请稍后重试。');
    }
    const data = await response.json().catch(() => null);
    if (!response.ok) {
      const message = typeof data?.error === 'string' ? data.error.slice(0, 450) : '';
      throw new ApiError(message || `请求失败（${response.status}）。`, response.status);
    }
    return data;
  }

  function timeLabel(value, formatter = shortTime) {
    if (!value) return '—';
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? '—' : formatter.format(date);
  }

  function attemptTime(run) {
    return run?.started_at || run?.finished_at || null;
  }

  function formatTime(node, value, formatter = shortTime) {
    node.textContent = timeLabel(value, formatter);
    if (value) node.title = `${timeLabel(value, fullTime)} 北京时间`;
    else node.removeAttribute('title');
    if (node.tagName === 'TIME') {
      if (value) node.dateTime = value;
      else node.removeAttribute('datetime');
    }
  }

  function checkStatus(run, type) {
    const value = run?.checks?.[type]?.status;
    if (!quizChecks.has(type) && value === 'pass') return 'reference';
    if (value === 'pending' && run?.started_at && !run.finished_at) return 'running';
    return Object.hasOwn(statusLabels, value) ? value : 'pending';
  }

  function statusLabel(run, type) {
    if (run?.checks?.[type]?.superseded) return '旧题记录（不计）';
    const value = checkStatus(run, type);
    if (quizChecks.has(type) && value === 'pass') return '答对';
    if (quizChecks.has(type) && value === 'fail') return '答错';
    return statusLabels[value];
  }

  function targetStatus(target) {
    if (target.running) return ['running', '巡检中'];
    if (target.automatic) return ['pass', '自动巡检'];
    return ['pending', '自动巡检关闭'];
  }

  function badge(node, status, label) {
    node.classList.remove(...Object.keys(statusLabels).map(value => `is-${value}`));
    node.classList.add(`is-${status}`);
    const dot = element('i', 'dot');
    dot.setAttribute('aria-hidden', 'true');
    node.replaceChildren(dot, document.createTextNode(label));
  }

  function metric(value, suffix) {
    return Number.isFinite(value) && value >= 0 ? `${number.format(value)} ${suffix}` : `— ${suffix}`;
  }

  function cacheRate(result) {
    const input = result?.input_tokens;
    const cached = result?.cached_tokens;
    if (!Number.isFinite(input) || input <= 0 || !Number.isFinite(cached) || cached < 0) return '缓存率 —';
    return `缓存率 ${new Intl.NumberFormat('zh-CN', { style: 'percent', maximumFractionDigits: 1 }).format(Math.min(1, cached / input))}`;
  }

  function renderGroups() {
    const groups = state.board.targets;
    $('group-count').textContent = `${groups.length} 个`;
    const focused = $('group-list').contains(document.activeElement) && document.activeElement.dataset.group;
    $('group-list').replaceChildren(...groups.map(group => {
      const id = String(group.group_id);
      const [status, label] = targetStatus(group);
      const item = button('group-button');
      item.setAttribute('aria-controls', 'target');
      item.setAttribute('aria-current', String(id === state.group));
      item.dataset.group = id;
      item.title = `${group.group_name} · ${label}`;
      const dot = element('i', `dot is-${status}`);
      const arrow = element('span', 'group-arrow', '›');
      arrow.setAttribute('aria-hidden', 'true');
      const name = element('span', 'group-name', group.group_name || `分组 ${id}`);
      if (group.model) name.append(element('small', '', group.model));
      item.append(dot, name, arrow);
      item.addEventListener('click', () => selectGroup(id));
      return item;
    }));
    if (focused) [...$('group-list').children].find(item => item.dataset.group === focused)?.focus({ preventScroll: true });
  }

  function selectGroup(id) {
    if (state.group === id) return;
    state.group = id;
    try { sessionStorage.setItem('pelican_selected_group', id); } catch { /* Storage may be disabled. */ }
    state.selection = null;
    $('run-details').open = false;
    for (const item of $('group-list').children) {
      item.setAttribute('aria-current', String(item.dataset.group === id));
    }
    renderTarget();
  }

  function activeGroup() {
    return state.board?.targets.find(target => String(target.group_id) === state.group);
  }

  function runId(run) {
    return run?.started_at || run?.finished_at || null;
  }

  function selectRun(run) {
    state.selection = runId(run);
    const group = activeGroup();
    if (!group) return;
    for (const bar of $('trends').querySelectorAll('.bar')) {
      bar.setAttribute('aria-pressed', String(bar.dataset.run === state.selection));
    }
    renderGallery(group, run);
    $('run-details').open = true;
  }

  function renderTrends(history) {
    const stripRuns = history.slice(0, maxStrip).reverse();
    $('record-summary').textContent = stripRuns.length ? `最近 ${stripRuns.length} 次 · 点击色条查看响应` : '等待首次巡检';
    $('timeline-labels').hidden = stripRuns.length < 2;
    const focused = $('trends').contains(document.activeElement) ? document.activeElement : null;
    $('trends').replaceChildren(...checks.map(({ id, name, icon: path }) => {
      const row = element('div', 'trend-row');
      const heading = element('div', 'check-title');
      heading.append(icon(path), document.createTextNode(name));
      const strip = element('div', 'strip');
      strip.setAttribute('role', 'group');
      strip.setAttribute('aria-label', `${name}巡检记录`);
      for (const run of stripRuns) {
        const bar = button(`bar is-${checkStatus(run, id)}`);
        const label = `${name} · ${timeLabel(attemptTime(run), fullTime)} · ${statusLabel(run, id)}`;
        bar.title = label;
        bar.dataset.run = runId(run);
        bar.dataset.check = id;
        bar.setAttribute('aria-label', label);
        bar.setAttribute('aria-pressed', String(Boolean(state.selection && state.selection === runId(run))));
        bar.addEventListener('click', () => selectRun(run));
        strip.append(bar);
      }
      if (!stripRuns.length) strip.append(element('div', 'bar-placeholder'));
      row.append(heading, strip);
      return row;
    }));
    if (focused) [...$('trends').querySelectorAll('.bar')].find(item => item.dataset.run === focused.dataset.run && item.dataset.check === focused.dataset.check)?.focus({ preventScroll: true });
  }

  function previewKey(type, run) {
    return `${state.group}:${type}:${runId(run)}`;
  }

  function previewFor(type, run) {
    if (checkStatus(run, type) !== 'reference') return null;
    const output = run.checks[type].text;
    if (typeof output !== 'string' || !output) return null;
    const id = previewKey(type, run);
    const previous = state.previews.get(id);
    if (previous?.text === output) return previous;
    if (previous?.url) URL.revokeObjectURL(previous.url);
    const svg = safeSvg(output);
    const preview = { text: output, url: svg ? URL.createObjectURL(new Blob([svg.content], { type: 'image/svg+xml' })) : null };
    state.previews.set(id, preview);
    return preview;
  }

  function renderDetails(run) {
    state.selectedDetail = run;
    $('run-details').hidden = !run;
    const content = $('run-output');
    content.replaceChildren();
    if (!run || !$('run-details').open) return;
    for (const { id, name } of checks) {
      const result = run.checks?.[id];
      const section = element('div');
      const elapsed = Number.isFinite(result?.elapsed_ms) ? result.elapsed_ms / 1000 : null;
      section.append(element('h4', '', name), element('small', '', [statusLabel(run, id), metric(elapsed, '秒'), metric(result?.output_tokens, 'tokens'), cacheRate(result)].join(' · ')));
      if (typeof result?.text === 'string' && result.text) {
        const raw = element('pre', '', result.text.length > 32768 ? `${result.text.slice(0, 32768)}\n…（已截断）` : result.text);
        raw.tabIndex = 0;
        section.append(raw);
      }
      content.append(section);
    }
  }

  function renderVisual(card, history, picked, used) {
    const { id, name, parts } = card;
    const valid = [];
    for (const run of history) {
      const preview = previewFor(id, run);
      if (!preview?.url) continue;
      valid.push({ run, preview });
      if (valid.length === maxThumbs + 1) break;
    }
    const visualRun = picked || valid[0]?.run || history[0];
    const preview = previewFor(id, visualRun);
    if (visualRun) used.add(previewKey(id, visualRun));
    const historyThumbs = valid.slice(1);
    // Include the newest preview as a way back when browsing an older run.
    const thumbnails = picked && picked !== valid[0]?.run ? valid.slice(0, maxThumbs) : historyThumbs;
    for (const { run } of thumbnails) used.add(previewKey(id, run));

    const { image } = parts;
    const visual = visualRun?.checks?.[id];
    const newest = history[0];
    parts['latest-status'].hidden = !newest;
    parts['latest-label'].hidden = !newest;
    parts['latest-time'].hidden = !newest;
    formatTime(parts['latest-time'], attemptTime(newest));
    if (newest) badge(parts['latest-status'], checkStatus(newest, id), statusLabel(newest, id));
    image.hidden = !preview?.url;
    parts.empty.hidden = Boolean(preview?.url);
    if (preview?.url) {
      if (image.getAttribute('src') !== preview.url) image.src = preview.url;
    } else {
      image.removeAttribute('src');
      parts['empty-message'].textContent = visualRun ? '此轮巡检没有可预览的 SVG。' : '等待模型生成 SVG。';
    }
    parts.label.textContent = picked ? '所选巡检' : preview?.url ? '最新可用样例' : '暂无可用样例';
    formatTime(parts.time, attemptTime(visualRun));
    parts.time.hidden = !visualRun;
    parts.elapsed.textContent = visualRun ? `耗时 ${metric(Number.isFinite(visual?.elapsed_ms) ? visual.elapsed_ms / 1000 : null, '秒')}` : '';
    parts.tokens.textContent = visualRun ? `输出 ${metric(visual?.output_tokens, 'Token')}` : '';
    parts.cache.textContent = visualRun ? cacheRate(visual) : '';

    const focused = parts.thumbs.contains(document.activeElement) && document.activeElement.dataset.run;
    parts['thumb-empty'].hidden = thumbnails.length > 0;
    parts.thumbs.replaceChildren(...thumbnails.map(({ run, preview: thumbPreview }) => {
      const thumb = button('thumb');
      thumb.dataset.run = runId(run);
      thumb.setAttribute('aria-label', `查看 ${timeLabel(attemptTime(run), fullTime)} 的${name}样例`);
      thumb.setAttribute('aria-pressed', String(run === visualRun));
      const stage = element('span', 'thumb-image');
      const smallImage = element('img');
      smallImage.alt = '';
      smallImage.src = thumbPreview.url;
      smallImage.addEventListener('error', () => smallImage.remove(), { once: true });
      stage.append(smallImage);
      thumb.append(stage, element('span', '', timeLabel(attemptTime(run))));
      thumb.addEventListener('click', () => selectRun(run));
      return thumb;
    }));
    if (focused) [...parts.thumbs.children].find(item => item.dataset.run === focused)?.focus({ preventScroll: true });
  }

  function renderGallery(target, picked) {
    const used = new Set();
    for (const card of visualCards.values()) renderVisual(card, target.history, picked, used);
    for (const [key, cached] of state.previews) {
      if (used.has(key)) continue;
      if (cached.url) URL.revokeObjectURL(cached.url);
      state.previews.delete(key);
    }
    const run = picked || target.history[0];
    renderTile(run, Boolean(picked));
    renderCandy(run, Boolean(picked));
    renderDetails(run);
  }

  function renderQuiz(run, picked, key, title) {
    const result = run?.checks?.[key];
    const status = checkStatus(run, key);
    badge($(`${key}-status`), status, statusLabel(run, key));
    $(`${key}-answer`).textContent = result?.superseded
      ? `本条是${title}上线前的记录，不计入本项结果`
      : result?.text
        ? `模型回答：${result.text}`
        : status === 'error' ? '本次检测任务执行失败' : status === 'running' ? '正在检测' : '暂无可显示的答案';
    $(`${key}-metrics`).textContent = run
      ? `输出 ${metric(result?.output_tokens, 'Token')} · ${cacheRate(result)} · 耗时 ${metric(Number.isFinite(result?.elapsed_ms) ? result.elapsed_ms / 1000 : null, '秒')}`
      : '';
    $(`${key}-time-label`).textContent = picked ? '所选巡检' : '最近巡检';
    formatTime($(`${key}-time`), attemptTime(run), fullTime);
  }

  function renderTile(run, picked) {
    renderQuiz(run, picked, 'tile', '瓷砖测试');
  }

  function renderCandy(run, picked) {
    renderQuiz(run, picked, 'candy', '糖果测试');
  }

  function initVisuals() {
    for (const check of visualChecks) {
      const visual = $('visual-template').content.firstElementChild.cloneNode(true);
      const parts = Object.fromEntries([...visual.querySelectorAll('[data-part]')].map(node => [node.dataset.part, node]));
      parts.name.textContent = check.name;
      parts.image.alt = `模型生成的${check.name} SVG`;
      parts.icon.append(icon(check.icon));
      parts.image.addEventListener('error', () => {
        parts.image.hidden = true;
        parts.empty.hidden = false;
        parts['empty-message'].textContent = '浏览器无法显示此 SVG。';
      });
      $('visuals').append(visual);
      visualCards.set(check.id, { ...check, parts });
    }
  }

  function renderTarget() {
    const target = activeGroup();
    if (!target) return;
    const [status, label] = targetStatus(target);
    $('target-name').textContent = target.group_name || `分组 ${state.group}`;
    $('target-model').textContent = target.model || '未指定模型';
    badge($('target-status'), status, label);
    formatTime($('last-run'), attemptTime(target.history[0]));
    formatTime($('next-run'), target.automatic ? target.next_run_at : null);
    if (!target.automatic) $('next-run').textContent = '已关闭';
    if (target.automatic && !target.next_run_at && target.running) $('next-run').textContent = '本轮完成后更新';
    const picked = state.selection && target.history.find(run => runId(run) === state.selection);
    if (!picked) state.selection = null;
    renderTrends(target.history);
    renderGallery(target, picked);
  }

  function renderBoard(data) {
    const previous = state.group;
    if (!data.targets.some(group => String(group.group_id) === previous)) {
      const initial = data.targets.find(group => String(group.group_id) === preferredGroup());
      state.group = initial ? String(initial.group_id) : data.targets.length ? String(data.targets[0].group_id) : null;
      state.selection = null;
    }
    $('interval').textContent = data.interval_minutes || 30;
    $('board').hidden = !data.targets.length;
    $('board-empty').hidden = Boolean(data.targets.length);
    if (!data.targets.length) {
      $('empty-title').textContent = '暂无巡检分组';
      $('empty-description').textContent = '管理员添加巡检目标后，结果会在这里公开显示。';
      for (const preview of state.previews.values()) if (preview.url) URL.revokeObjectURL(preview.url);
      state.previews.clear();
      return;
    }
    renderGroups();
    renderTarget();
  }

  function preferredGroup() {
    try { return sessionStorage.getItem('pelican_selected_group'); } catch { return null; }
  }

  async function loadBoard(force = false) {
    if (state.loading && !force) return;
    const sequence = ++state.boardRequest;
    state.loading = true;
    $('refresh').disabled = true;
    try {
      const data = await api('/public');
      if (sequence !== state.boardRequest) return;
      if (!Array.isArray(data?.targets)) throw new ApiError('看板返回的数据格式不正确。');
      data.targets = data.targets.filter(item => item && item.group_id != null).map(item => ({
        ...item, history: Array.isArray(item.history) ? item.history.filter(Boolean) : []
      }));
      $('board-notice').hidden = true;
      const signature = JSON.stringify(data.targets);
      const changed = !state.board || signature !== state.boardSignature || state.board.interval_minutes !== data.interval_minutes;
      state.board = data;
      state.boardSignature = signature;
      if (changed) renderBoard(data);
      syncAdminControls();
    } catch (error) {
      if (sequence !== state.boardRequest) return;
      $('board-message').textContent = state.board ? '巡检数据刷新失败，当前保留上次加载的结果。' : error.message;
      $('board-notice').hidden = false;
      if (!state.board) {
        $('empty-title').textContent = '暂时无法加载巡检看板';
        $('empty-description').textContent = '重新加载后可查看最新状态。';
      }
    } finally {
      if (sequence === state.boardRequest) {
        state.loading = false;
        $('refresh').disabled = false;
      }
    }
  }

  function options(select, placeholder, entries, selected = '') {
    const first = new Option(placeholder, '');
    first.disabled = true;
    select.replaceChildren(first, ...entries.map(({ id, name }) => new Option(name, String(id))));
    select.value = String(selected);
    if (select.selectedIndex < 0) select.selectedIndex = 0;
  }

  function groupKeys(groupId) {
    return state.admin?.keys.filter(key => String(key.group_id) === String(groupId)) || [];
  }

  function adminTarget(groupId = $('admin-group').value) {
    return state.admin?.targets.find(target => String(target.group_id) === String(groupId));
  }

  function adminMessage(message = '', error = false) {
    $('admin-message').textContent = message;
    $('admin-message').classList.toggle('is-error', error);
  }

  function showAdmin(visible) {
    $('admin').hidden = !visible;
    $('admin-link').hidden = !visible;
    if (!visible && $('delete-dialog').open) $('delete-dialog').close();
  }

  function syncAdminControls() {
    const group = $('admin-group').value;
    const saved = adminTarget(group);
    const busy = state.adminBusy;
    const publicGroup = state.board?.targets.find(target => String(target.group_id) === group);
    $('target-fields').disabled = !state.admin || busy;
    $('admin-key').disabled = groupKeys(group).length === 0;
    $('admin-model').disabled = state.modelLoading || !state.modelList.length;
    $('admin-save').disabled = busy || !group || !$('admin-key').value || !$('admin-model').value;
    $('admin-run').disabled = busy || !saved || Boolean(publicGroup?.running);
    $('admin-delete').disabled = busy || !saved || Boolean(publicGroup?.running);
    $('model-retry').disabled = busy || state.modelLoading;
  }

  function adminError(error) {
    if ([401, 403].includes(error.status)) {
      state.admin = null;
      ++state.modelRequest;
      showAdmin(false);
      return;
    }
    adminMessage(error.message, true);
  }

  async function loadModels(preferred = '', report = true) {
    const keyId = Number($('admin-key').value);
    const request = ++state.modelRequest;
    state.modelList = [];
    state.modelLoading = Boolean(keyId);
    $('model-retry').hidden = true;
    if (report) adminMessage();
    options($('admin-model'), keyId ? '正在加载模型…' : '先选择站内 API Key', []);
    syncAdminControls();
    if (!keyId) return;
    try {
      const data = await api('/admin/models', { admin: true, method: 'POST', body: { key_id: keyId } });
      if (request !== state.modelRequest) return;
      if (!Array.isArray(data?.models)) throw new ApiError('无法读取模型列表。');
      state.modelList = [...new Set(data.models.filter(model => typeof model === 'string' && model.trim()))];
      const models = state.modelList.map(model => ({ id: model, name: model }));
      options($('admin-model'), models.length ? '选择模型' : '此 Key 暂无可用模型', models, preferred || (models.length === 1 ? models[0].id : ''));
      if (preferred && !state.modelList.includes(preferred)) adminMessage('已保存的模型不在此 Key 的当前列表中。', true);
      if (!models.length) $('model-retry').hidden = false;
    } catch (error) {
      if (request !== state.modelRequest) return;
      options($('admin-model'), '模型加载失败', []);
      $('model-retry').hidden = false;
      adminError(error);
    } finally {
      if (request === state.modelRequest) {
        state.modelLoading = false;
        syncAdminControls();
      }
    }
  }

  function selectAdminGroup(report = true) {
    const group = $('admin-group').value;
    const saved = adminTarget(group);
    const keys = groupKeys(group).map(key => ({ id: key.id, name: key.name || `API Key ${key.id}` }));
    const selected = saved?.key_id || (keys.length === 1 ? keys[0].id : '');
    const placeholder = group ? (keys.length ? '选择站内 API Key' : '此分组没有可用的管理员 Key') : '先选择分组';
    options($('admin-key'), placeholder, keys, selected);
    $('admin-automatic').checked = saved ? Boolean(saved.automatic) : false;
    return loadModels(saved?.model, report);
  }

  async function loadAdmin() {
    const request = ++state.adminRequest;
    const adminToken = token();
    ++state.modelRequest;
    state.admin = null;
    showAdmin(false);
    syncAdminControls();
    if (!adminToken) return;
    try {
      const data = await api('/admin/board', { admin: true });
      if (request !== state.adminRequest || adminToken !== token()) return;
      if (![data?.groups, data?.keys, data?.targets].every(Array.isArray)) throw new ApiError('无法读取管理员设置。');
      state.admin = data;
      const entries = data.groups.filter(group => group.supported !== false).map(group => ({ id: group.id, name: group.name || `分组 ${group.id}` }));
      const selected = data.targets[0]?.group_id || (entries.length === 1 ? entries[0].id : '');
      options($('admin-group'), entries.length ? '选择分组' : '暂无支持巡检的分组', entries, selected);
      showAdmin(true);
      await selectAdminGroup();
    } catch (error) {
      if (request === state.adminRequest) adminError(error);
    }
  }

  async function saveTarget(event) {
    event.preventDefault();
    if ($('admin-save').disabled) return;
    const groupId = Number($('admin-group').value);
    const keyId = Number($('admin-key').value);
    const model = $('admin-model').value;
    const automatic = $('admin-automatic').checked;
    if (!groupKeys(groupId).some(key => Number(key.id) === keyId) || !state.modelList.includes(model)) return;
    const request = state.adminRequest;
    state.adminBusy = true;
    adminMessage('正在保存…');
    syncAdminControls();
    try {
      await api('/admin/target', { admin: true, method: 'PUT', body: { group_id: groupId, key_id: keyId, model, automatic } });
      if (request !== state.adminRequest || !state.admin) return;
      const group = state.admin.groups.find(item => Number(item.id) === groupId);
      state.admin.targets = state.admin.targets.filter(target => Number(target.group_id) !== groupId);
      state.admin.targets.push({ group_id: groupId, key_id: keyId, group_name: group?.name, model, automatic });
      adminMessage('已保存巡检目标。');
      await loadBoard(true);
      if (state.board?.targets.some(target => String(target.group_id) === String(groupId))) selectGroup(String(groupId));
    } catch (error) {
      if (request === state.adminRequest) adminError(error);
    } finally {
      state.adminBusy = false;
      syncAdminControls();
    }
  }

  async function runTarget() {
    const saved = adminTarget();
    if (!saved || $('admin-run').disabled) return;
    if (String(saved.key_id) !== $('admin-key').value || saved.model !== $('admin-model').value || Boolean(saved.automatic) !== $('admin-automatic').checked) {
      adminMessage('当前选项有改动。请先保存巡检目标。', true);
      return;
    }
    const request = state.adminRequest;
    state.adminBusy = true;
    adminMessage('正在提交巡检…');
    syncAdminControls();
    try {
      await api('/admin/run', { admin: true, method: 'POST', body: { group_id: Number(saved.group_id) } });
      if (request !== state.adminRequest) return;
      adminMessage('已提交巡检，完成后会更新公开记录。');
      await loadBoard(true);
    } catch (error) {
      if (request === state.adminRequest) adminError(error);
    } finally {
      state.adminBusy = false;
      syncAdminControls();
    }
  }

  async function deleteTarget() {
    const saved = adminTarget(state.deleteGroup);
    $('delete-dialog').close();
    if (!saved || state.adminBusy) return;
    const request = state.adminRequest;
    state.adminBusy = true;
    adminMessage('正在删除…');
    syncAdminControls();
    try {
      await api(`/admin/target/${encodeURIComponent(saved.group_id)}`, { admin: true, method: 'DELETE' });
      if (request !== state.adminRequest || !state.admin) return;
      state.admin.targets = state.admin.targets.filter(target => String(target.group_id) !== String(saved.group_id));
      await selectAdminGroup(false);
      adminMessage('已删除巡检目标。');
      await loadBoard(true);
    } catch (error) {
      if (request === state.adminRequest) adminError(error);
    } finally {
      state.adminBusy = false;
      syncAdminControls();
    }
  }

  // SVG sanitizer from the interactive Pelican test. Only Blob image URLs are rendered.
  const svgNs = 'http://www.w3.org/2000/svg';
  const xlinkNs = 'http://www.w3.org/1999/xlink';
  const svgElements = new Set(`svg g defs symbol use style title desc path circle rect line polyline polygon ellipse
    linearGradient radialGradient stop pattern marker clipPath mask text tspan textPath filter feBlend feColorMatrix
    feComponentTransfer feComposite feConvolveMatrix feDiffuseLighting feDisplacementMap feDistantLight feDropShadow
    feFlood feFuncA feFuncB feFuncG feFuncR feGaussianBlur feMerge feMergeNode feMorphology feOffset fePointLight
    feSpecularLighting feSpotLight feTile feTurbulence`.split(/\s+/));
  const presentation = new Set(`fill fill-opacity fill-rule stroke stroke-width stroke-opacity stroke-linecap stroke-linejoin
    stroke-miterlimit stroke-dasharray stroke-dashoffset opacity clip-path clip-rule color color-interpolation
    color-interpolation-filters display visibility vector-effect shape-rendering text-rendering paint-order filter mask
    marker-start marker-mid marker-end stop-color stop-opacity flood-color flood-opacity lighting-color font-family
    font-size font-weight font-style text-decoration text-anchor dominant-baseline alignment-baseline baseline-shift
    letter-spacing word-spacing transform transform-origin mix-blend-mode isolation white-space`.split(/\s+/));
  const svgAttributes = new Set(`id class x y x1 y1 x2 y2 width height viewBox preserveAspectRatio d points pathLength
    cx cy r rx ry dx dy rotate textLength lengthAdjust gradientUnits gradientTransform spreadMethod fx fy fr offset
    patternUnits patternContentUnits patternTransform markerUnits markerWidth markerHeight refX refY orient
    clipPathUnits maskUnits maskContentUnits transform transform-origin startOffset method spacing lengthAdjust
    filterUnits primitiveUnits in in2 result stdDeviation mode operator k1 k2 k3 k4 type values order kernelMatrix
    divisor bias targetX targetY edgeMode kernelUnitLength preserveAlpha surfaceScale diffuseConstant specularConstant
    specularExponent limitingConeAngle scale xChannelSelector yChannelSelector azimuth elevation z pointsAtX pointsAtY
    pointsAtZ radius baseFrequency numOctaves seed stitchTiles slope intercept amplitude exponent tableValues`.split(/\s+/));
  const localReference = /^#[a-z0-9_.:-]+$/i;
  const localPaint = /^url\(\s*(?:#[a-z0-9_.:-]+|"#[a-z0-9_.:-]+"|'#[a-z0-9_.:-]+')\s*\)$/i;
  const safeFunctions = /\b(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color|matrix|translate[xy]?|rotate|scale[xy]?|skew[xy]?)\(/gi;

  function safeValue(value) {
    return localPaint.test(value) || (/^[a-z0-9.,%\s_+'"#()\-]*$/i.test(value)
      && !/[(@]/.test(value.replace(safeFunctions, '')));
  }

  function safeDeclarations(source) {
    return source.split(';').flatMap(declaration => {
      const match = /^\s*([a-z-]+)\s*:\s*([\s\S]*?)\s*$/i.exec(declaration);
      if (!match) return [];
      const name = match[1].toLowerCase();
      return presentation.has(name) && safeValue(match[2]) ? [`${name}:${match[2]}`] : [];
    }).join(';');
  }

  function safeStylesheet(source) {
    const rules = [];
    for (const rule of source.replace(/\/\*[\s\S]*?\*\//g, '').matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
      const selector = rule[1].trim();
      if (!/^[a-z0-9_*#.\s>,+~:-]+$/i.test(selector)) continue;
      const declarations = safeDeclarations(rule[2]);
      if (declarations) rules.push(`${selector}{${declarations}}`);
    }
    return rules.join('\n');
  }

  function safeSvg(output) {
    const maxLength = 512 * 1024;
    if (output.length > maxLength || /<!\s*(?:DOCTYPE|ENTITY)\b/i.test(output)) return null;
    const start = output.search(/<svg(?=[\s/>])/);
    const ends = [...output.matchAll(/<\/svg\s*>/g)];
    if (start < 0 || !ends.length) return null;
    const last = ends[ends.length - 1];
    const source = output.slice(start, last.index + last[0].length);
    const parsed = new DOMParser().parseFromString(source, 'image/svg+xml');
    const root = parsed.documentElement;
    if (root.localName !== 'svg' || (root.namespaceURI !== svgNs && root.namespaceURI !== null)
        || parsed.querySelector('parsererror')) return null;

    // Rebuild the image in a fresh SVG document. Keep graphic elements and fragment-only references.
    const clean = document.implementation.createDocument(svgNs, null);
    let filtered = false;
    let nodeCount = 0;
    function copyNode(node, depth) {
      if (++nodeCount > 8000 || depth > 96) throw new Error('SVG too complex');
      if (node.nodeType === Node.TEXT_NODE || node.nodeType === Node.CDATA_SECTION_NODE) return clean.createTextNode(node.textContent);
      if (node.nodeType === Node.COMMENT_NODE) return null;
      if (node.nodeType !== Node.ELEMENT_NODE || (node.namespaceURI !== svgNs && node.namespaceURI !== null) || !svgElements.has(node.localName)) {
        filtered = true;
        return null;
      }
      const tag = node.localName;
      const target = clean.createElementNS(svgNs, tag);
      for (const attribute of node.attributes) {
        const { name, localName, namespaceURI } = attribute;
        const value = attribute.value.trim();
        if (namespaceURI === 'http://www.w3.org/2000/xmlns/') continue;
        if (localName === 'href' && (namespaceURI === null || namespaceURI === xlinkNs)
            && /^(?:use|textPath|pattern|linearGradient|radialGradient)$/.test(tag) && localReference.test(value)) {
          target.setAttribute('href', value);
        } else if (namespaceURI === null && name === 'style') {
          const style = safeDeclarations(value);
          if (style) target.setAttribute('style', style);
          if (!style && value) filtered = true;
        } else if (namespaceURI === null && (svgAttributes.has(name) || presentation.has(name)) && safeValue(value)) {
          target.setAttribute(name, value);
        } else {
          filtered = true;
        }
      }
      if (tag === 'style') {
        const stylesheet = safeStylesheet(node.textContent);
        if (stylesheet) target.textContent = stylesheet;
        if (!stylesheet && node.textContent.trim()) filtered = true;
      } else {
        for (const child of node.childNodes) {
          const safeChild = copyNode(child, depth + 1);
          if (safeChild) target.append(safeChild);
        }
      }
      return target;
    }
    try {
      clean.append(copyNode(root, 0));
      return { content: new XMLSerializer().serializeToString(clean), filtered };
    } catch {
      return null;
    }
  }

  $('refresh').addEventListener('click', () => loadBoard(true));
  $('admin-link').addEventListener('click', () => {
    const select = $('admin-group');
    if (state.group && select.value !== state.group && [...select.options].some(option => option.value === state.group)) {
      select.value = state.group;
      selectAdminGroup();
    }
  });
  $('run-details').addEventListener('toggle', () => {
    if (state.selectedDetail) renderDetails(state.selectedDetail);
  });
  $('admin-group').addEventListener('change', () => selectAdminGroup());
  $('admin-key').addEventListener('change', () => loadModels(adminTarget()?.model));
  $('admin-model').addEventListener('change', syncAdminControls);
  $('model-retry').addEventListener('click', () => loadModels(adminTarget()?.model));
  $('target-form').addEventListener('submit', saveTarget);
  $('admin-run').addEventListener('click', runTarget);
  $('admin-delete').addEventListener('click', () => {
    const saved = adminTarget();
    if (!saved) return;
    state.deleteGroup = saved.group_id;
    $('delete-message').textContent = `从公开看板移除「${saved.group_name || `分组 ${saved.group_id}`}」并停止该分组的巡检。`;
    $('delete-dialog').showModal();
  });
  $('cancel-delete').addEventListener('click', () => $('delete-dialog').close());
  $('confirm-delete').addEventListener('click', deleteTarget);
  window.addEventListener('storage', event => { if (event.key === 'auth_token' || event.key === null) loadAdmin(); });
  window.addEventListener('pagehide', event => {
    if (event.persisted) return;
    for (const preview of state.previews.values()) if (preview.url) URL.revokeObjectURL(preview.url);
  });
  document.addEventListener('visibilitychange', () => { if (!document.hidden) loadBoard(); });
  window.setInterval(() => { if (!document.hidden) loadBoard(); }, 30000);

  initEmbeddedView();
  initVisuals();
  loadBoard();
  loadAdmin();
})();
