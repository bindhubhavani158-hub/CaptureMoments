/* =========================================================================
   CaptureMoments — Shared Frontend API & UI Utilities
   ========================================================================= */

const CM = {
  escapeHtml(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  },

  formatCurrency(amount) {
    const num = Number(amount || 0);
    return "₹" + num.toLocaleString("en-IN");
  },

  formatDate(dateStr) {
    if (!dateStr) return "—";
    const parsed = new Date(dateStr + "T00:00:00");
    if (Number.isNaN(parsed.getTime())) return dateStr;
    return parsed.toLocaleDateString("en-IN", {
      weekday: "short",
      day: "numeric",
      month: "short",
      year: "numeric",
    });
  },

  formatTimestamp(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleString("en-IN", {
      day: "numeric",
      month: "short",
      hour: "2-digit",
      minute: "2-digit",
    });
  },

  toast(message, type = "info") {
    let container = document.getElementById("toast-container");
    if (!container) {
      container = document.createElement("div");
      container.id = "toast-container";
      container.className = "toast-container";
      document.body.appendChild(container);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transform = "translateY(8px)";
      el.style.transition = "all 200ms ease";
      setTimeout(() => el.remove(), 220);
    }, 3800);
  },

  async api(url, options = {}) {
    const headers = Object.assign(
      { "Content-Type": "application/json" },
      options.headers || {}
    );
    const resp = await fetch(url, {
      credentials: "same-origin",
      ...options,
      headers,
    });
    let data = {};
    try {
      data = await resp.json();
    } catch (_e) {
      data = {};
    }
    if (!resp.ok) {
      const err = new Error(data.error || `Request failed (${resp.status})`);
      err.status = resp.status;
      err.payload = data;
      throw err;
    }
    return data;
  },

  renderStudioCard(p) {
    const nextAvail = p.next_available
      ? `Next: ${CM.escapeHtml(p.next_available)}`
      : `${p.open_slot_count || 0} open slots`;
    return `
      <article class="studio-card">
        <a href="/photographer/${encodeURIComponent(p.photographer_id)}" class="studio-card-media">
          <img src="${CM.escapeHtml(p.cover_image)}" alt="${CM.escapeHtml(p.studio_name)} — ${CM.escapeHtml(p.specialty)} photography" loading="lazy">
          <span class="studio-specialty-tag">${CM.escapeHtml(p.specialty)}</span>
        </a>
        <div class="studio-card-body">
          <div class="studio-card-top">
            <div>
              <h3 class="studio-card-title">
                <a href="/photographer/${encodeURIComponent(p.photographer_id)}">${CM.escapeHtml(p.name)}</a>
              </h3>
              <div class="studio-card-sub">${CM.escapeHtml(p.studio_name)} · ${CM.escapeHtml(p.city)}</div>
            </div>
            <div class="rating-text"><span class="star">★</span> ${Number(p.rating || 0).toFixed(1)}</div>
          </div>
          <p class="muted small" style="margin:4px 0 0;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;">
            ${CM.escapeHtml(p.bio)}
          </p>
          <div class="studio-card-footer">
            <div class="price-tag">
              <strong>${CM.formatCurrency(p.hourly_rate)}</strong><span> / hr</span>
            </div>
            <div style="text-align:right;">
              <div class="slot-hint">${nextAvail}</div>
              <a href="/photographer/${encodeURIComponent(p.photographer_id)}" class="btn btn-outline btn-sm mt-1">View & Book</a>
            </div>
          </div>
        </div>
      </article>
    `;
  },

  openModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.add("open");
  },

  closeModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.remove("open");
  },
};

document.addEventListener("DOMContentLoaded", () => {
  // Mobile nav toggle
  const menuBtn = document.getElementById("mobile-menu-btn");
  const navLinks = document.getElementById("nav-links");
  if (menuBtn && navLinks) {
    menuBtn.addEventListener("click", () => navLinks.classList.toggle("open"));
  }

  // Logout button handler
  const logoutBtn = document.getElementById("nav-logout-btn");
  if (logoutBtn) {
    logoutBtn.addEventListener("click", async () => {
      try {
        await CM.api("/api/auth/logout", { method: "POST" });
        CM.toast("Signed out successfully.", "info");
        setTimeout(() => {
          window.location.href = "/";
        }, 450);
      } catch (err) {
        CM.toast(err.message, "error");
      }
    });
  }

  // Close modals on backdrop click
  document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
    backdrop.addEventListener("click", (e) => {
      if (e.target === backdrop) backdrop.classList.remove("open");
    });
  });

  // Escape key closes open modal
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      document.querySelectorAll(".modal-backdrop.open").forEach((m) => m.classList.remove("open"));
    }
  });
});
