async function refresh() {
  const res = await fetch('/api/list');
  const files = await res.json();
  const list = document.getElementById('list');
  list.innerHTML = '';
  files.forEach(f => {
    const div = document.createElement('div');
    div.className = 'card';
    const v = document.createElement('video');
    v.src = f.url;
    v.preload = 'metadata';
    v.width = 320;
    v.muted = true;
    v.addEventListener('mouseenter', () => startPreview(v));
    v.addEventListener('mouseleave', () => stopPreview(v));
    v.addEventListener('click', (e) => openModal(f.url));
    div.appendChild(v);
    const label = document.createElement('div');
    label.textContent = f.filename;
    div.appendChild(label);
    list.appendChild(div);
  });
}

function startPreview(video) {
  video.currentTime = 0;
  video.play();
  // pause after 10s
  video._previewTimeout = setTimeout(() => {
    try { video.pause(); } catch(e){}
  }, 10000);
}

function stopPreview(video) {
  if (video._previewTimeout) clearTimeout(video._previewTimeout);
  try { video.pause(); video.currentTime = 0; } catch(e){}
}

function openModal(url) {
  const modal = document.getElementById('playerModal');
  const player = document.getElementById('player');
  player.src = url;
  modal.style.display = 'block';
  player.play();
}

function closeModal() {
  const modal = document.getElementById('playerModal');
  const player = document.getElementById('player');
  player.pause();
  player.src = '';
  modal.style.display = 'none';
}

setInterval(refresh, 3000);
refresh();
