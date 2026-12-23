// Builds the QAIL website navigation on every page of the book.
document.addEventListener('DOMContentLoaded', function () {
    if (document.querySelector('.nav')) {
        return;
    }

    const home = '/';
    const name = 'QAIL';
    const repository = 'https://github.com/qail-io/qail';
    const current = '/docs';
    const navLinks = [
        { href: '/', label: 'Home' },
        { href: '/playground', label: 'Playground' },
        { href: '/expressions', label: 'Expressions' },
        { href: '/docs', label: 'Docs' },
        { href: '/drivers', label: 'Drivers' },
        { href: '/blog', label: 'Blog' },
        { href: '/status', label: 'Status' },
        { href: '/roadmap', label: 'Roadmap' },
        { href: '/changelog', label: 'Changelog' }
    ];

    const linksHtml = navLinks
        .map((link) => `<a href="${link.href}"${link.href === current ? ' aria-current="page"' : ''}>${link.label}</a>`)
        .join('');

    const nav = document.createElement('nav');
    nav.className = 'nav';
    nav.setAttribute('aria-label', 'Main');
    nav.innerHTML = `
        <div class="nav-container">
            <a href="${home}" class="nav-logo">
                <svg viewBox="0 0 270 247" fill="none" aria-hidden="true">
                    <circle cx="123" cy="123" r="95" stroke="var(--blue)" stroke-width="55"></circle>
                    <path d="M124 160 198 247" stroke="var(--paper)" stroke-width="12"></path>
                    <path d="M128 161h72l70 86h-70z" fill="var(--blue)"></path>
                </svg>
                <span>${name}</span>
            </a>
            <div class="nav-links">
                ${linksHtml}
                <a href="${repository}" target="_blank" rel="noopener">
                    <svg class="nav-mark" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
                        <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"></path>
                    </svg>
                    GitHub
                    <svg class="nav-arrow" viewBox="0 0 14 14" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true">
                        <path d="M1.5 12.5 12 2M3.5 1.5h9v9"></path>
                    </svg>
                </a>
            </div>
            <button class="mobile-toggle" type="button" aria-label="Toggle menu" aria-expanded="false" aria-controls="mobileMenu">
                <span></span>
            </button>
        </div>
    `;

    const mobileMenu = document.createElement('div');
    mobileMenu.className = 'mobile-menu';
    mobileMenu.id = 'mobileMenu';
    mobileMenu.innerHTML = `
        ${linksHtml}
        <a href="${repository}" target="_blank" rel="noopener">GitHub</a>
    `;

    document.body.insertBefore(nav, document.body.firstChild);
    document.body.insertBefore(mobileMenu, nav.nextSibling);

    const toggleButton = nav.querySelector('.mobile-toggle');

    function setMenu(open) {
        mobileMenu.classList.toggle('active', open);
        toggleButton.setAttribute('aria-expanded', String(open));
    }

    toggleButton.addEventListener('click', () => setMenu(!mobileMenu.classList.contains('active')));

    mobileMenu.querySelectorAll('a').forEach((link) => {
        link.addEventListener('click', () => setMenu(false));
    });

    document.addEventListener('keydown', function (event) {
        if (event.key === 'Escape') {
            setMenu(false);
        }
    });
});
