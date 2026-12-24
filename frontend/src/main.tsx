import { useEffect, useState, useRef } from 'react'
import { createRoot } from 'react-dom/client'
import {
  ArrowRight,
  ArrowLeft,
  Bookmark,
  Search,
  Heart,
  LogOut,
  X,
  BookOpen,
  Eye,
  Flame,
  RotateCw,
  MessageCircle,
  Type,
} from 'lucide-react'
import { api, failure, stored, type Article, type Rank, type Ranking, type Session } from './api'
import { Scene } from './Scene'
import { Discussion, clearCommentDrafts } from './Discussion'
import './style.css'

function Brand() {
  return (
    <span className="brand">
      <svg width="35" height="35" viewBox="0 0 36 36" aria-hidden="true" fill="currentColor">
        <path d="M0 6q8 0 15 6l2 19Q11 25 3 25zM36 6q-8 0-15 6l-2 19q6-6 14-6z" />
        <path d="M11 2q6 1 9 6l-2 5-5-5z" />
      </svg>
      WeBook
    </span>
  )
}

function Auth({
  close,
  done,
  notice,
}: {
  close: () => void
  done: (s: Session) => void
  notice: string
}) {
  const [signup, change] = useState(false)
  const [busy, wait] = useState(false)
  const [error, setError] = useState('')
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    dialog.current?.showModal()
  }, [])
  async function submit(form: HTMLFormElement) {
    const data = Object.fromEntries(new FormData(form))
    if (new TextEncoder().encode(String(data.password)).length > 72) {
      setError('密码不能超过 72 字节')
      return
    }
    setError('')
    wait(true)
    try {
      if (signup) {
        await api('/users/signup', undefined, data)
        change(false)
      }
      done(await api<Session>('/users/login', undefined, data))
    } catch (e) {
      setError(failure(e))
    } finally {
      wait(false)
    }
  }
  return (
    <dialog ref={dialog} onCancel={close} aria-labelledby="authTitle">
      <button className="close" aria-label="关闭" onClick={close}>
        <X size={20} />
      </button>
      <Brand />
      <h2 id="authTitle">{signup ? '创建阅读账号' : '欢迎回来'}</h2>
      <p className="muted">{notice || '登录后即可阅读全文、点赞和参与讨论。'}</p>
      <form
        onSubmit={(e) => {
          e.preventDefault()
          void submit(e.currentTarget)
        }}
      >
        <label>
          邮箱
          <input
            name="email"
            type="email"
            placeholder="name@example.com"
            required
            autoComplete="email"
          />
        </label>
        <label>
          密码
          <input
            name="password"
            type="password"
            required
            minLength={signup ? 8 : 1}
            placeholder={signup ? '至少 8 个字符，最多 72 字节' : '请输入密码'}
            autoComplete={signup ? 'new-password' : 'current-password'}
          />
        </label>
        {error && <p role="alert">{error}</p>}
        <button className="solid" disabled={busy}>
          {busy ? '请稍候…' : signup ? '注册并登录' : '登录'}
        </button>
      </form>
      <button
        className="more"
        disabled={busy}
        onClick={() => {
          change(!signup)
          setError('')
        }}
      >
        {signup ? '已有账号？去登录' : '还没有账号？免费注册'}
      </button>
    </dialog>
  )
}

function Stats({ item }: { item: Rank }) {
  return (
    <span className="stats">
      <Eye size={16} />
      {item.read_count.toLocaleString()}
      <Heart size={15} />
      {item.like_count.toLocaleString()}
    </span>
  )
}
function Reader({
  id,
  user,
  back,
  save,
  saved,
}: {
  id: number
  user: Session
  back: () => void
  save: () => void
  saved: boolean
}) {
  const path = '/articles/pub/' + id
  const [article, setArticle] = useState<Article>()
  const [error, setError] = useState('')
  const [large, setLarge] = useState(false)
  const [busy, setBusy] = useState(false)
  async function read() {
    setError('')
    try {
      setArticle(await api<Article>(path, user.token))
    } catch (e) {
      setError(failure(e))
    }
  }
  useEffect(() => {
    void read()
    window.scrollTo(0, 0)
  }, [id, user.token])
  const stats = article?.interaction
  async function like() {
    if (!stats || !article || busy) return
    setBusy(true)
    setError('')
    try {
      await api('/articles/pub/like', user.token, { id, like: !stats.liked })
      setArticle({
        ...article,
        interaction: {
          liked: !stats.liked,
          like_count: Math.max(0, stats.like_count + (stats.liked ? -1 : 1)),
        },
      })
    } catch (e) {
      setError(failure(e))
    } finally {
      setBusy(false)
    }
  }
  return (
    <main className="reading">
      <div className="line">
        <button onClick={back}>
          <ArrowLeft size={18} />
          返回文章列表
        </button>
        <div className="row">
          <button
            title="切换字号"
            aria-label="切换字号"
            aria-pressed={large}
            onClick={() => setLarge(!large)}
          >
            <Type size={19} />
          </button>
          <button className={saved ? 'accent' : ''} onClick={save}>
            <Bookmark size={18} fill={saved ? 'currentColor' : 'none'} />
            {saved ? '已收藏' : '收藏'}
          </button>
        </div>
      </div>
      {!article ? (
        error ? (
          <p role="alert">
            {error} <button onClick={read}>重试</button>
          </p>
        ) : (
          <p>正在打开文章…</p>
        )
      ) : (
        <>
          <article>
            <h1>{article.title}</h1>
            <div className="row muted">
              <BookOpen size={16} />
              {article.content.length} 字 <span>·</span>约 {Math.ceil(article.content.length / 350)} 分钟
            </div>
            <div className={'prose ' + (large ? 'large' : '')}>
              {article.content
                .split(/\r?\n/)
                .map((s) => s.trim())
                .filter(Boolean)
                .map((s, i) =>
                  s.length < 18 && !/[。！？]/.test(s) ? (
                    <h2 key={i}>{s}</h2>
                  ) : (
                    <p key={i}>{s}</p>
                  ),
                )}
            </div>
            <div className="actions">
              {stats ? (
                <button
                  className={'like ' + (stats.liked ? 'liked' : '')}
                  aria-pressed={stats.liked}
                  disabled={busy}
                  onClick={like}
                >
                  <Heart size={18} fill={stats.liked ? 'currentColor' : 'none'} />
                  {stats.liked ? '已点赞' : '点赞'} · {stats.like_count}
                </button>
              ) : (
                <button onClick={read}>互动暂不可用，点击重试</button>
              )}
              <button onClick={() => document.getElementById('discussion')?.scrollIntoView()}>
                <MessageCircle size={18} />
                写评论
              </button>
            </div>
            {error && <p role="alert">{error}</p>}
          </article>
          <Discussion key={user.uid + path} path={path} user={user} />
        </>
      )}
    </main>
  )
}

function currentSession(): Session | undefined {
  try {
    const s = JSON.parse(sessionStorage.getItem('webook.session') || 'null')
    if (s?.until > Date.now()) return s
  } catch {
    /* Ignore a stale tab cache. */
  }
}
function App() {
  const [rank, setRank] = useState<Ranking>()
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)
  const [bookmarks, update] = useState<Rank[]>(() => stored('webook.books', []))
  const [query, setQuery] = useState('')
  const [library, setLibrary] = useState(false)
  const [order, sort] = useState('score')
  const [user, login] = useState(currentSession)
  const [auth, show] = useState(false)
  const [notice, setNotice] = useState('')
  const [id, select] = useState<number>()
  const [out, setOut] = useState(false)
  const [profile, setProfile] = useState(false)
  const [toast, say] = useState('')
  async function refresh() {
    setLoading(true)
    setError('')
    try {
      setRank(await api<Ranking>('/articles/ranking'))
    } catch (e) {
      setError(failure(e))
    } finally {
      setLoading(false)
    }
  }
  useEffect(() => {
    void refresh()
  }, [])
  useEffect(() => {
    function expire(e: Event) {
      if ((e as CustomEvent).detail !== user?.token) return
      clearCommentDrafts()
      sessionStorage.removeItem('webook.session')
      login(undefined)
      setNotice('登录已过期，请重新登录。')
      show(true)
      setProfile(false)
    }
    window.addEventListener('expired', expire)
    return () => window.removeEventListener('expired', expire)
  }, [user])
  useEffect(() => {
    if (!toast) return
    const t = setTimeout(() => say(''), 2800)
    return () => clearTimeout(t)
  }, [toast])
  function open(aid: number) {
    select(aid)
    if (!user) {
      setNotice('')
      show(true)
    }
  }
  function home(shelf = false) {
    if (id) void refresh()
    select(undefined)
    setQuery('')
    setLibrary(shelf)
    setProfile(false)
    window.scrollTo(0, 0)
  }
  async function logout() {
    setOut(true)
    try {
      await api('/users/logout', user?.token, undefined, 'POST')
      say('已退出登录')
    } catch {
      say('已清除本地登录，服务端退出未确认')
    } finally {
      clearCommentDrafts()
      sessionStorage.removeItem('webook.session')
      login(undefined)
      show(false)
      home()
      setOut(false)
    }
  }
  const items = rank?.items || []
  const isSaved = (n: number) => bookmarks.some((x) => x.article_id === n)
  function toggle(item: Rank) {
    const saved = isSaved(item.article_id)
    const next = saved ? bookmarks.filter((b) => b.article_id !== item.article_id) : [item, ...bookmarks]
    try {
      localStorage.setItem('webook.books', JSON.stringify(next))
      update(next)
      say(saved ? '已移出书架' : '已收藏到本机书架')
    } catch {
      say('浏览器未允许本地存储')
    }
  }
  const featured = !library && !query && order === 'score' ? items[0] : undefined
  const cards = (
    library ? bookmarks.map((b) => items.find((x) => x.article_id === b.article_id) || b) : items
  )
    .filter((x) => x !== featured && x.title.toLowerCase().includes(query.trim().toLowerCase()))
    .sort((a, b) =>
      order === 'read'
        ? b.read_count - a.read_count
        : order === 'like'
          ? b.like_count - a.like_count
          : 0,
    )
  const selected = items.find((x) => x.article_id === id) || bookmarks.find((x) => x.article_id === id)
  function pin(a: Rank) {
    const on = isSaved(a.article_id)
    return (
      <button
        className={'pin ' + (on ? 'accent' : '')}
        aria-label={(on ? '取消收藏 ' : '收藏 ') + a.title}
        aria-pressed={on}
        onClick={() => toggle(a)}
      >
        <Bookmark size={18} fill={on ? 'currentColor' : 'none'} />
      </button>
    )
  }
  return (
    <>
      <header>
        <div className="wrap top">
          <button onClick={() => home()}>
            <Brand />
          </button>
          <nav>
            <button className={!library ? 'active' : ''} onClick={() => home()}>
              发现
            </button>
            <button className={library ? 'active' : ''} onClick={() => home(true)}>
              我的书架
            </button>
          </nav>
          <div className="spacer" />
          {!(id && user) && (
            <div className="search">
              <Search size={18} />
              <input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                type="search"
                aria-label="搜索文章"
                placeholder="搜索文章标题"
              />
            </div>
          )}
          {user ? (
            <div className="profile">
              <button className="avatar" aria-label="读者菜单" onClick={() => setProfile(!profile)}>
                {String(user.uid).slice(-2)}
              </button>
              {profile && (
                <button className="logout" onClick={logout} disabled={out}>
                  <LogOut size={16} />
                  退出登录
                </button>
              )}
            </div>
          ) : (
            <button
              className="solid"
              onClick={() => {
                setNotice('')
                show(true)
              }}
            >
              登录 / 注册
            </button>
          )}
        </div>
      </header>
      {user && id && selected ? (
        <Reader
          key={id}
          id={id}
          user={user}
          back={() => {
            select(undefined)
            void refresh()
          }}
          save={() => toggle(selected)}
          saved={isSaved(id)}
        />
      ) : (
        <main className="wrap">
          {error && (
            <p role="alert">
              {error} <button onClick={refresh}>重新加载</button>
            </p>
          )}
          {featured && (
            <section className="hero">
              <Scene />
              <div className="feature">
                <div className="kicker">
                  <Flame size={18} fill="currentColor" />
                  热榜第一 <i /> TOP 01
                </div>
                <h1>
                  {featured.title.split(/(?<=，)/).map((part, i) => (
                    <span key={i}>{part}</span>
                  ))}
                </h1>
                <Stats item={featured} />
                <div className="row">
                  <button className="solid" onClick={() => open(featured.article_id)}>
                    开始阅读 <ArrowRight size={17} />
                  </button>
                  {pin(featured)}
                </div>
              </div>
            </section>
          )}
          <div className="heading">
            <h2>{library ? '我的书架' : query ? '搜索结果' : '热门文章'}</h2>
            <small>
              {library
                ? '保存在本机'
                : rank
                  ? (rank.stale ? '缓存快照 · ' : '更新于 ') +
                    new Date(rank.generated_at).toLocaleTimeString('zh-CN', {
                      hour: '2-digit',
                      minute: '2-digit',
                    })
                  : ''}
            </small>
            <button aria-label="刷新热榜" disabled={loading} onClick={refresh}>
              <RotateCw size={14} />
            </button>
            <div className="spacer" />
            <select value={order} aria-label="排序" onChange={(e) => sort(e.target.value)}>
              <option value="score">{library ? '最近收藏' : '综合排序'}</option>
              <option value="read">最多阅读</option>
              <option value="like">最多点赞</option>
            </select>
          </div>
          <div className="cards">
            {cards.map((item) => (
              <section className="card" key={item.article_id}>
                <button className="open" onClick={() => open(item.article_id)}>
                  <div className="cover">
                    <Scene variant={(Math.abs(item.article_id - 43) % 4) + 1} />
                  </div>
                  <h3>{item.title}</h3>
                </button>
                <div className="line">
                  <Stats item={item} />
                  {pin(item)}
                </div>
              </section>
            ))}
          </div>
          {!cards.length && !featured && !error && (
            <div className="empty">
              <BookOpen size={34} />
              {loading
                ? '正在获取热榜…'
                : query
                  ? '没有找到匹配标题'
                  : library
                    ? '书架还是空的，试试收藏一篇文章。'
                    : '暂无上榜文章'}
            </div>
          )}
        </main>
      )}
      {auth && (
        <Auth
          notice={notice}
          close={() => {
            show(false)
            select(undefined)
          }}
          done={(s) => {
            sessionStorage.setItem(
              'webook.session',
              JSON.stringify({ ...s, until: Date.now() + s.expires_in * 1000 }),
            )
            login(s)
            show(false)
          }}
        />
      )}
      {toast && (
        <div role="status" className="toast">
          {toast}
        </div>
      )}
    </>
  )
}
createRoot(document.getElementById('root')!).render(<App />)
