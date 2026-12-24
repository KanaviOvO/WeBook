// Original layered landscape. Each edition uses the same print plates with
// a different palette and foreground motif.
const palettes = [
  ['#ffead3', '#ff8947', '#ffbf78', '#f69960', '#dc6438', '#883d30', '#452d30'],
  ['#def0e6', '#ffe9a0', '#acd7bd', '#68b4a5', '#41897f', '#275c5b', '#153c42'],
  ['#e6e4fb', '#fff9db', '#d0bfe9', '#a897da', '#7868b0', '#4a4887', '#35305d'],
  ['#f9e3c2', '#fff2b8', '#f7c581', '#e39752', '#b8724c', '#8a4d3c', '#403436'],
  ['#d7ecfa', '#fff8d7', '#afdaea', '#81b3ce', '#5289b3', '#315c84', '#203452'],
]
export function Scene({ variant = 0 }: { variant?: number }) {
  const [sky, sun, mist, far, mid, near, ink] = palettes[variant % palettes.length]
  return (
    <svg aria-hidden="true" className="scene" viewBox="0 0 660 340" preserveAspectRatio="xMidYMid slice">
      <defs>
        <filter id={'grain' + variant}>
          <feTurbulence type="fractalNoise" baseFrequency=".7" numOctaves="3" stitchTiles="stitch" />
        </filter>
        <path
          id={'pine' + variant}
          d="M0 0l-4 21 2-1-6 16 4-2-7 15 5-2-7 14 11-3v10h4V58l10 3-6-14 5 2-7-15 4 2-6-16 2 1Z"
        />
      </defs>
      <path fill={sky} d="M0 0h660v340H0z" />
      <circle cx={variant ? 344 : 405} cy={variant ? 139 : 134} r={variant ? 86 : 89} fill={sun} />
      {variant % 5 === 2 && <circle cx="312" cy="105" r="80" fill={sky} />}
      <g fill="#fff9e9" opacity=".8">
        <path d="M26 124q32-4 69-6 22-15 71-10 19-22 57-8 54 0 68 11l70 7-175 2zM380 77q79-7 108-6 17-18 48-14 35-9 49 4 44 0 68 9zM390 132l135-8 28 4-21 4z" />
      </g>
      <path
        fill={mist}
        d="M0 206L90 163 141 164 171 151 199 160 282 105 324 133 343 131 388 157 436 168 524 139 571 155 632 114 660 109V340H0Z"
      />
      <path
        fill={far}
        d="M0 185Q54 190 106 167L185 190 251 157 299 174 352 148 407 180 458 172 552 101 577 119 608 90 660 134V340H0Z"
      />
      <path
        fill={mid}
        d="M0 193C112 157 160 234 247 193S324 191 398 201Q499 179 518 162T606 119L660 105V340H0Z"
      />
      <path fill={sky} d="M90 216L539 203 660 340H0Z" />
      <path
        fill={mist}
        d="M155 222l232-7-47 7 156-1-92 10-122-4zM181 247l223-5-15 4 117 7-283-1zM202 279l98-15 118 10-57 6-122 5z"
      />
      <path
        fill={near}
        d="M0 202Q81 184 140 197T250 215L301 233 87 250 0 240ZM395 212Q425 199 475 192T553 155L606 183 541 217Z"
      />
      <g fill={near}>
        {[138, 175, 184, 201, 244, 460, 469, 483, 505, 511, 528, 540, 560].map((x, i) => (
          <use
            key={i}
            href={'#pine' + variant}
            transform={'translate('.concat(
              String(x),
              ' ',
              String((x > 400 ? 194 - (x - 460) * 0.29 : 210) - 18 - (i % 3) * 6),
              ') scale(',
              String(0.32 + (i % 3) * 0.14),
              ')',
            )}
          />
        ))}
      </g>
      {variant % 3 === 1 ? (
        <g transform="translate(320 187)">
          <path d="M0 58l27-54v54zM32 19v38h24z" fill="#fff8dc" />
          <path fill={ink} d="M-5 60h68l-10 7H3zM28 0h2v60h-2z" />
        </g>
      ) : variant % 3 === 2 ? (
        <g fill={near} transform="translate(230 112)">
          <path d="M0 90h78V51L40 31 0 51Z" />
          <path fill={ink} d="M-9 52L40 22l49 30H70L40 37 10 52ZM58 17h9v24h-9Z" />
          <path fill={sun} d="M13 61h15v14H13zm26 0h19v29H39Z" />
        </g>
      ) : (
        <g transform="translate(335 184)">
          <path d="M-9 36h26l-5 8H-5Z" fill={ink} />
          <path d="M1 0v33h18z" fill="#fff9e3" />
          <path d="M-1 8v25h-14z" fill={near} />
        </g>
      )}
      <path
        fill={near}
        d="M0 228Q105 213 176 239T297 296L340 340H0ZM311 340C359 287 372 279 447 253Q505 236 520 180L660 137V340Z"
      />
      <path fill={ink} d="M0 263Q125 240 204 272T341 340H0ZM298 340Q402 297 496 285T660 216V340Z" />
      <g fill={ink}>
        {[51, 72, 96, 124, 133, 162, 575, 604, 636, 657].map((x, i) => (
          <use
            key={i}
            href={'#pine' + variant}
            transform={
              'translate(' +
              x +
              ' ' +
              (x > 550 ? 108 - (i % 3) * 42 : 162 + (i % 3) * 23) +
              ') scale(' +
              (x > 550 ? 2.4 + (i % 3) * 0.5 : 1.8 - (i % 3) * 0.36) +
              ')'
            }
          />
        ))}
      </g>
      {!variant && (
        <g transform="translate(473 153)">
          <path d="M7 51q-15 18-8 31l19 27 14-7-13-26 27 2-9-21z" fill={ink} />
          <path d="M9 43q19-24 40-12l12 43q-22 16-48-3z" fill="#f0511d" />
          <path d="M25 20q-3 11 11 18 16-2 15-20z" fill="#ffce97" />
          <path fill={ink} d="M16 23Q10 1 33-1q24-3 24 25l18 40-30-13-6-30z" />
          <path fill="#fff2c7" d="M-21 32L2 36l12-10 9 24-14 11-22-5z" />
          <path fill="#ffbc77" d="M-21 32L2 36l7 25-22-5z" />
          <path d="M34 53l-22 9" stroke="#ed471a" strokeWidth="11" strokeLinecap="round" />
          <path fill={ink} d="M-47 88l88-8 28 25-95 29z" />
        </g>
      )}
      <g stroke={ink} strokeWidth="2" fill="none" strokeLinecap="round">
        <path d="M249 76q7-2 11 5 3-8 10-9M277 49q10 1 14 8 3-9 12-10M309 80q5-2 9 3 3-6 7-6" />
      </g>
      <rect
        width="100%"
        height="100%"
        opacity=".11"
        filter={'url(#grain' + variant + ')'}
        style={{ mixBlendMode: 'multiply' }}
      />
    </svg>
  )
}
