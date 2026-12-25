# Примеры вывода `check`

Получено запуском на демо-базе с намеренно испорченными данными и локальным S3. Длинные таблицы сокращены.

## content

`python pipeline.py check --section content` → код 1

```text
content ────────────────────────────────────────────────────────────────────────────────────────────
content: показатели

  показатель                   значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  всего тайтлов                6
  с kodik_id                   5
  без kodik_id                 1
  с shikimori_id               5
  без shikimori_id             1
  без постера                  1
  без backdrop                 6
  пустой meta.title            2
  пустой meta.description      3
  без жанров                   1
  с жанрами вне genres.json    1
  франшиз                      1
  добавлено за 7 дн.           6
  дубли kodik_id (групп)       1
  дубли shikimori_id (групп)   1

По типу

  type     count
 ━━━━━━━━━━━━━━━━
  series   6

По статусу выхода

  status     count
 ━━━━━━━━━━━━━━━━━━
  released   3
  ongoing    2
  anons      1

Жанры вне genres.json
(топ-10)

  жанр             тайтлов
 ━━━━━━━━━━━━━━━━━━━━━━━━━━
  неведомый жанр   1

Франшизы по числу сезонов (топ-10)

  franchise_id   сезонов   пример
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  f1             4         Фрирен

Недавно обновлённые (топ-10)

  id   тайтл            updated_at
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  6    Анонс            2026-12-25 04:52
  5    Клинок (дубль)   2026-12-25 04:52
  4    Клинок           2026-12-25 04:52
  3    Ванпанчмен       2026-12-25 04:52
  2    Фрирен 2         2026-12-25 04:52
  1    Фрирен           2026-12-25 04:52

Самые старые записи (топ-10)

  id   тайтл            updated_at
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  1    Фрирен           2026-12-25 04:52
  2    Фрирен 2         2026-12-25 04:52
  3    Ванпанчмен       2026-12-25 04:52
  4    Клинок           2026-12-25 04:52
  5    Клинок (дубль)   2026-12-25 04:52
  6    Анонс            2026-12-25 04:52

Дубли kodik_id

  type     kodik_id   записей   content.id
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  series   k4         2         {4,5}

Дубли shikimori_id

  type     shikimori_id   записей   content.id
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  series   300            2         {4,5}

Проблемы по приоритету

  уровень   секция    проблема                                              кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  ERROR     content   content.poster_id указывает на несуществующую media   1
  ERROR     content   дубли kodik_id в пределах type                        1
  WARNING   content   тайтлы без backdrop                                   6
  WARNING   content   пустой meta.description                               3
  WARNING   content   пустой meta.title                                     2
  WARNING   content   дубли shikimori_id в пределах type                    1
  WARNING   content   тайтлы без жанров                                     1
  WARNING   content   тайтлы без постера                                    1
  WARNING   content   тайтлы с unmapped-жанрами                             1

ИТОГ: ERRORS (errors: 2, warnings: 7)
```

`… --json`

```json
{
  "verdict": "ERRORS",
  "exit_code": 1,
  "counts": {
    "errors": 2,
    "warnings": 7
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "content": {
      "metrics": {
        "total": 6,
        "with_kodik_id": 5,
        "without_kodik_id": 1,
        "with_shikimori_id": 5,
        "without_shikimori_id": 1,
        "without_poster_id": 1,
        "without_backdrop_id": 6,
        "empty_meta_title": 2,
        "empty_meta_description": 3,
        "without_genres": 1,
        "with_unmapped_genres": 1,
        "franchises": 1,
        "added_recent": 6,
        "duplicate_kodik_id": 1,
        "duplicate_shikimori_id": 1
      },
      "tables": {
        "by_type": [
          {
            "type": "series",
            "count": 6
          }
        ],
        "by_release_status": [
          {
            "status": "released",
            "count": 3
          },
          {
            "status": "ongoing",
            "count": 2
          },
          {
            "status": "anons",
            "count": 1
          }
        ],
        "unmapped_genres": [
          {
            "жанр": "неведомый жанр",
            "тайтлов": 1
          }
        ],
        "top_franchises": [
          {
            "franchise_id": "f1",
            "сезонов": 4,
            "пример": "Фрирен"
          }
        ],
        "recent": [
          {
            "id": 6,
            "тайтл": "Анонс",
            "updated_at": "2026-12-25 04:52"
          },
          {
            "id": 5,
            "тайтл": "Клинок (дубль)",
            "updated_at": "2026-12-25 04:52"
          },
          {
            "id": 4,
            "тайтл": "Клинок",
            "updated_at": "2026-12-25 04:52"
          },
          {
            "id": 3,
            "тайтл": "Ванпанчмен",
            "updated_at": "2026-12-25 04:52"
          }
        ],
        "oldest": [
          {
            "id": 1,
            "тайтл": "Фрирен",
            "updated_at": "2026-12-25 04:52"
          },
          {
            "id": 2,
            "тайтл": "Фрирен 2",
            "updated_at": "2026-12-25 04:52"
          },
          {
            "id": 3,
            "тайтл": "Ванпанчмен",
            "updated_at": "2026-12-25 04:52"
          },
          {
            "id": 4,
            "тайтл": "Клинок",
            "updated_at": "2026-12-25 04:52"
          }
        ],
        "duplicates_kodik_id": [
          {
            "type": "series",
            "kodik_id": "k4",
            "записей": 2,
            "content.id": "{4,5}"
          }
        ],
        "duplicates_shikimori_id": [
          {
            "type": "series",
            "shikimori_id": "300",
            "записей": 2,
            "content.id": "{4,5}"
          }
        ]
      },
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "ERROR",
      "section": "content",
      "code": "broken_poster_id",
      "message": "content.poster_id указывает на несуществующую media",
      "count": 1
    },
    {
      "severity": "ERROR",
      "section": "content",
      "code": "duplicate_kodik_id",
      "message": "дубли kodik_id в пределах type",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "content",
      "code": "no_backdrop_id",
      "message": "тайтлы без backdrop",
      "count": 6
    },
    {
      "severity": "WARNING",
      "section": "content",
      "code": "empty_meta_description",
      "message": "пустой meta.description",
      "count": 3
    },
    {
      "severity": "WARNING",
      "section": "content",
      "code": "empty_meta_title",
      "message": "пустой meta.title",
      "count": 2
    },
    {
      "severity": "WARNING",
      "section": "content",
      "code": "duplicate_shikimori_id",
      "message": "дубли shikimori_id в пределах type",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "content",
      "code": "no_genres",
      "message": "тайтлы без жанров",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "content",
      "code": "no_poster_id",
      "message": "тайтлы без постера",
      "count": 1
    }
  ]
}
```

## seasons

`python pipeline.py check --section seasons` → код 1

```text
seasons ────────────────────────────────────────────────────────────────────────────────────────────
seasons: показатели

  показатель                          значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  всего сезонов                       7
  сезонов без эпизодов                3
  сезонов №0 (спецвыпуски)            1
  дубли (content_id, season_number)   1

Тайтлы с несколькими сезонами
(топ-10)

  content.id   тайтл      сезонов
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  1            Фрирен     2
  2            Фрирен 2   2

Дубли сезонов

  content_id   season_number   строк
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  2            1               2

Проблемы по приоритету

  уровень   секция    проблема                            кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  ERROR     seasons   дубли сезонов (чинит fix-seasons)   1
  WARNING   seasons   сезоны без эпизодов                 3

ИТОГ: ERRORS (errors: 1, warnings: 1)
```

`… --json`

```json
{
  "verdict": "ERRORS",
  "exit_code": 1,
  "counts": {
    "errors": 1,
    "warnings": 1
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "seasons": {
      "metrics": {
        "total": 7,
        "without_episodes": 3,
        "specials": 1,
        "duplicates": 1
      },
      "tables": {
        "most_seasons": [
          {
            "content.id": 1,
            "тайтл": "Фрирен",
            "сезонов": 2
          },
          {
            "content.id": 2,
            "тайтл": "Фрирен 2",
            "сезонов": 2
          }
        ],
        "duplicate_seasons": [
          {
            "content_id": 2,
            "season_number": 1,
            "строк": 2
          }
        ]
      },
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "ERROR",
      "section": "seasons",
      "code": "duplicate_seasons",
      "message": "дубли сезонов (чинит fix-seasons)",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "seasons",
      "code": "empty_seasons",
      "message": "сезоны без эпизодов",
      "count": 3
    }
  ]
}
```

## episodes

`python pipeline.py check --section episodes` → код 1

```text
episodes ───────────────────────────────────────────────────────────────────────────────────────────
episodes: показатели

  показатель                                     значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  всего серий                                    29
  с airing_at                                    15
  без airing_at                                  14
  вышедшие                                       15
  будущие                                        0
  без player_link                                5
  серии-сироты                                   1
  серий с несколькими озвучками                  3
  озвучек на серию (среди серий с источниками)   1.38

Тайтлы-рекордсмены (топ-10)

  content.id   тайтл        серий
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  2            Фрирен 2     11
  4            Клинок       10
  1            Фрирен       4
  3            Ванпанчмен   3

Заполненность airing_at по времени
добавления серии

  добавлены   серий   с датой   % с датой
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  за 7 дн.    29      15        51.7

Ближайшие серии по расписанию
(топ-10)

  тайтл    серия   эфир (UTC)
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Фрирен   5       2026-12-26 04:52

Проблемы по приоритету

  уровень   секция     проблема                                          кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  ERROR     episodes   серии без существующего сезона (episode→season)   1
  WARNING   episodes   серии без player_link                             5

ИТОГ: ERRORS (errors: 1, warnings: 1)
```

`… --json`

```json
{
  "verdict": "ERRORS",
  "exit_code": 1,
  "counts": {
    "errors": 1,
    "warnings": 1
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "episodes": {
      "metrics": {
        "total": 29,
        "with_airing_at": 15,
        "without_airing_at": 14,
        "aired": 15,
        "upcoming": 0,
        "without_player_link": 5,
        "orphans": 1,
        "multi_source": 3,
        "avg_voiceovers": 1.38
      },
      "tables": {
        "most_episodes": [
          {
            "content.id": 2,
            "тайтл": "Фрирен 2",
            "серий": 11
          },
          {
            "content.id": 4,
            "тайтл": "Клинок",
            "серий": 10
          },
          {
            "content.id": 1,
            "тайтл": "Фрирен",
            "серий": 4
          },
          {
            "content.id": 3,
            "тайтл": "Ванпанчмен",
            "серий": 3
          }
        ],
        "airing_fill": [
          {
            "добавлены": "за 7 дн.",
            "серий": 29,
            "с датой": 15,
            "% с датой": 51.7
          }
        ],
        "next_episodes": [
          {
            "тайтл": "Фрирен",
            "серия": 5,
            "эфир (UTC)": "2026-12-26 04:52"
          }
        ]
      },
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "ERROR",
      "section": "episodes",
      "code": "orphan_episodes",
      "message": "серии без существующего сезона (episode→season)",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "episodes",
      "code": "no_player_link",
      "message": "серии без player_link",
      "count": 5
    }
  ]
}
```

## voiceovers

`python pipeline.py check --section voiceovers` → код 1

```text
voiceovers ─────────────────────────────────────────────────────────────────────────────────────────
voiceovers: показатели

  показатель                     значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  озвучек в БД                   3
  озвучек в voiceovers.json      45
  есть в файле, нет в БД         42
  есть в БД, нет в файле         0
  без kodik_translation_id       1
  источников (episode_sources)   12
  источников без озвучки         1

Не загружены
(sync-voiceovers)

  slug
 ━━━━━━━━━━━━━━━━━
  amazing-dubbing
  amber
  anibaza
  anibreeze
  aniclub
  anicore
  anicosmic
  anifame
  anifate
  anifilm
  anijoy
  anilane
  anileague-tv
  aniliberty
  animani
  animaunt

Без
kodik_translation_id

  slug       название
 ━━━━━━━━━━━━━━━━━━━━━
  jam-club   JAM CLUB

Серий по озвучкам

  озвучка     серий
 ━━━━━━━━━━━━━━━━━━━
  AniLibria   8
  AniDub      3
  JAM CLUB    0

Проблемы по приоритету

  уровень   секция       проблема                             кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  ERROR     voiceovers   источники без ссылки на озвучку      1
  WARNING   voiceovers   озвучки из файла не загружены в БД   42
  WARNING   voiceovers   озвучки без kodik_translation_id     1

ИТОГ: ERRORS (errors: 1, warnings: 2)
```

`… --json`

```json
{
  "verdict": "ERRORS",
  "exit_code": 1,
  "counts": {
    "errors": 1,
    "warnings": 2
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "voiceovers": {
      "metrics": {
        "in_db": 3,
        "in_file": 45,
        "not_synced": 42,
        "outside_file": 0,
        "without_kodik_id": 1,
        "sources": 12,
        "sources_without_voiceover": 1
      },
      "tables": {
        "not_synced": [
          {
            "slug": "amazing-dubbing"
          },
          {
            "slug": "amber"
          },
          {
            "slug": "anibaza"
          },
          {
            "slug": "anibreeze"
          }
        ],
        "without_kodik_id": [
          {
            "slug": "jam-club",
            "название": "JAM CLUB"
          }
        ],
        "distribution": [
          {
            "озвучка": "AniLibria",
            "серий": 8
          },
          {
            "озвучка": "AniDub",
            "серий": 3
          },
          {
            "озвучка": "JAM CLUB",
            "серий": 0
          }
        ]
      },
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "ERROR",
      "section": "voiceovers",
      "code": "sources_without_voiceover",
      "message": "источники без ссылки на озвучку",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "voiceovers",
      "code": "voiceovers_not_synced",
      "message": "озвучки из файла не загружены в БД",
      "count": 42
    },
    {
      "severity": "WARNING",
      "section": "voiceovers",
      "code": "no_kodik_translation_id",
      "message": "озвучки без kodik_translation_id",
      "count": 1
    }
  ]
}
```

## users

`python pipeline.py check --section users` → код 0

```text
users ──────────────────────────────────────────────────────────────────────────────────────────────
users: показатели

  показатель         значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  пользователей      4
  создано за 7 дн.   4
  без роли           1
  без email          1

Роли

  роль    пользователей
 ━━━━━━━━━━━━━━━━━━━━━━━
  user    2
  admin   1
  —       1

Последние регистрации

  id   логин           создан
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  4    n***@y***.ru    2026-12-25 04:52
  3    —               2026-12-25 04:52
  2    o***@m***.ru    2026-12-25 04:52
  1    i***@g***.com   2026-12-25 04:52

Проблемы по приоритету

  уровень   секция   проблема                 кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  WARNING   users    пользователи без email   1
  WARNING   users    пользователи без роли    1

ИТОГ: WARNINGS (errors: 0, warnings: 2)
```

`… --json`

```json
{
  "verdict": "WARNINGS",
  "exit_code": 0,
  "counts": {
    "errors": 0,
    "warnings": 2
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "users": {
      "metrics": {
        "total": 4,
        "created_recent": 4,
        "without_role": 1,
        "without_email": 1
      },
      "tables": {
        "roles": [
          {
            "роль": "user",
            "пользователей": 2
          },
          {
            "роль": "admin",
            "пользователей": 1
          },
          {
            "роль": "—",
            "пользователей": 1
          }
        ],
        "recent": [
          {
            "id": 4,
            "логин": "n***@y***.ru",
            "создан": "2026-12-25 04:52"
          },
          {
            "id": 3,
            "логин": "—",
            "создан": "2026-12-25 04:52"
          },
          {
            "id": 2,
            "логин": "o***@m***.ru",
            "создан": "2026-12-25 04:52"
          },
          {
            "id": 1,
            "логин": "i***@g***.com",
            "создан": "2026-12-25 04:52"
          }
        ]
      },
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "WARNING",
      "section": "users",
      "code": "users_without_email",
      "message": "пользователи без email",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "users",
      "code": "users_without_role",
      "message": "пользователи без роли",
      "count": 1
    }
  ]
}
```

## media

`python pipeline.py check --section media --s3` → код 1

```text
media ──────────────────────────────────────────────────────────────────────────────────────────────
media: показатели

  показатель                   значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  записей media                4
  суммарный размер по БД, МБ   0.5
  дубли по asset-<sha256>      1
  в failed                     2
  незавершённых дольше суток   1
  объектов в бакете            4
  объём бакета, МБ             1.1
  media без объекта в бакете   1
  объектов без записи media    1

Media по использованию

  тип      записей   МБ
 ━━━━━━━━━━━━━━━━━━━━━━━━
  poster   4         0.5

Одно содержимое — несколько media

  ключ                                                                           строк
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  media/asset-ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb   2

Стадии posters

  тип        статус    count
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  backdrop   failed    2
  poster     linked    1
  poster     pending   1

Повторяющиеся ошибки
(топ-10)

  причина          count
 ━━━━━━━━━━━━━━━━━━━━━━━━
  HTTP 404 <url>   2

Самые большие объекты (топ-10)

  ключ                                                                                 КБ
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  old/orphan.png                                                                       879
  media/asset-ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb-1.jpg   98
  media/asset-ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb.jpg     98
  poster-one.jpg                                                                       49

media без объекта
(первые 10)

  media.id   filename
 ━━━━━━━━━━━━━━━━━━━━━
  4          lost.jpg

Объекты-сироты (первые
10)

  ключ             КБ
 ━━━━━━━━━━━━━━━━━━━━━━
  old/orphan.png   879

Проблемы по приоритету

  уровень   секция   проблема                                            кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  ERROR     media    записи media без файла в бакете                     1
  WARNING   media    картинки в статусе failed (posters --stage retry)   2
  WARNING   media    дубли media по содержимому                          1
  WARNING   media    объекты-сироты в бакете                             1
  WARNING   media    картинки застряли в pipeline_media_assets           1

ИТОГ: ERRORS (errors: 1, warnings: 4)
```

`… --json`

```json
{
  "verdict": "ERRORS",
  "exit_code": 1,
  "counts": {
    "errors": 1,
    "warnings": 4
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "media": {
      "metrics": {
        "records": 4,
        "db_bytes": 0.5,
        "duplicate_assets": 1,
        "registry_failed": 2,
        "registry_stuck": 1,
        "objects": 4,
        "bucket_mb": 1.1,
        "media_without_object": 1,
        "orphan_objects": 1
      },
      "tables": {
        "by_type": [
          {
            "тип": "poster",
            "записей": 4,
            "МБ": 0.5
          }
        ],
        "duplicate_assets": [
          {
            "ключ": "media/asset-ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb",
            "строк": 2
          }
        ],
        "registry_status": [
          {
            "тип": "backdrop",
            "статус": "failed",
            "count": 2
          },
          {
            "тип": "poster",
            "статус": "linked",
            "count": 1
          },
          {
            "тип": "poster",
            "статус": "pending",
            "count": 1
          }
        ],
        "registry_errors": [
          {
            "причина": "HTTP 404 <url>",
            "count": 2
          }
        ],
        "largest": [
          {
            "ключ": "old/orphan.png",
            "КБ": 879
          },
          {
            "ключ": "media/asset-ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb-1.jpg",
            "КБ": 98
          },
          {
            "ключ": "media/asset-ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb.jpg",
            "КБ": 98
          },
          {
            "ключ": "poster-one.jpg",
            "КБ": 49
          }
        ],
        "missing_objects": [
          {
            "media.id": 4,
            "filename": "lost.jpg"
          }
        ],
        "orphan_objects": [
          {
            "ключ": "old/orphan.png",
            "КБ": 879
          }
        ]
      },
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "ERROR",
      "section": "media",
      "code": "media_without_object",
      "message": "записи media без файла в бакете",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "media",
      "code": "registry_failed",
      "message": "картинки в статусе failed (posters --stage retry)",
      "count": 2
    },
    {
      "severity": "WARNING",
      "section": "media",
      "code": "duplicate_assets",
      "message": "дубли media по содержимому",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "media",
      "code": "orphan_objects",
      "message": "объекты-сироты в бакете",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "media",
      "code": "registry_stuck",
      "message": "картинки застряли в pipeline_media_assets",
      "count": 1
    }
  ]
}
```

## schedule

`python pipeline.py check --section schedule` → код 0

```text
schedule ───────────────────────────────────────────────────────────────────────────────────────────
schedule: показатели

  показатель                       значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  тайтлов в состоянии              2
  с missing > 0                    0
  перепроверено (проверок > 1)     1
  последняя проверка (UTC)         2026-12-25 03:52
  с airing_at, но не в состоянии   1
  ongoing без next_episode_at      1

Нестыковки (первые 10)

  content.id   тайтл
 ━━━━━━━━━━━━━━━━━━━━━━━
  2            Фрирен 2

Онгоинги без расписания
(первые 10)

  content.id   тайтл
 ━━━━━━━━━━━━━━━━━━━━━━━━━
  3            Ванпанчмен

Проблемы по приоритету

  уровень   секция     проблема                             кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  WARNING   schedule   онгоинги без расписания              1
  WARNING   schedule   тайтлы с датами вне schedule-state   1

ИТОГ: WARNINGS (errors: 0, warnings: 2)
```

`… --json`

```json
{
  "verdict": "WARNINGS",
  "exit_code": 0,
  "counts": {
    "errors": 0,
    "warnings": 2
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "schedule": {
      "metrics": {
        "in_state": 2,
        "with_missing": 0,
        "rechecked": 1,
        "last_checked": "2026-12-25 03:52",
        "dated_not_in_state": 1,
        "ongoing_without_next": 1
      },
      "tables": {
        "dated_not_in_state": [
          {
            "content.id": 2,
            "тайтл": "Фрирен 2"
          }
        ],
        "ongoing_without_next": [
          {
            "content.id": 3,
            "тайтл": "Ванпанчмен"
          }
        ]
      },
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "WARNING",
      "section": "schedule",
      "code": "ongoing_without_next",
      "message": "онгоинги без расписания",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "schedule",
      "code": "schedule_mismatch",
      "message": "тайтлы с датами вне schedule-state",
      "count": 1
    }
  ]
}
```

## health

`python pipeline.py check --section health --s3` → код 1

```text
health ─────────────────────────────────────────────────────────────────────────────────────────────
health: показатели

  показатель               значение
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  вердикт                  ERRORS
  проблем уровня ERROR     6
  проблем уровня WARNING   19
  проверка заняла, с       0.02

Проблемы по приоритету

  уровень   секция       проблема                                              кол-во
 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  ERROR     content      content.poster_id указывает на несуществующую media   1
  ERROR     content      дубли kodik_id в пределах type                        1
  ERROR     seasons      дубли сезонов (чинит fix-seasons)                     1
  ERROR     media        записи media без файла в бакете                       1
  ERROR     episodes     серии без существующего сезона (episode→season)       1
  ERROR     voiceovers   источники без ссылки на озвучку                       1
  WARNING   voiceovers   озвучки из файла не загружены в БД                    42
  WARNING   content      тайтлы без backdrop                                   6
  WARNING   episodes     серии без player_link                                 5
  WARNING   content      пустой meta.description                               3
  WARNING   seasons      сезоны без эпизодов                                   3
  WARNING   content      пустой meta.title                                     2
  WARNING   media        картинки в статусе failed (posters --stage retry)     2
  WARNING   media        дубли media по содержимому                            1
  WARNING   content      дубли shikimori_id в пределах type                    1
  WARNING   content      тайтлы без жанров                                     1
  WARNING   voiceovers   озвучки без kodik_translation_id                      1
  WARNING   content      тайтлы без постера                                    1
  WARNING   schedule     онгоинги без расписания                               1
  WARNING   media        объекты-сироты в бакете                               1
  WARNING   media        картинки застряли в pipeline_media_assets             1
  WARNING   schedule     тайтлы с датами вне schedule-state                    1
  WARNING   content      тайтлы с unmapped-жанрами                             1
  WARNING   users        пользователи без email                                1
  WARNING   users        пользователи без роли                                 1

ИТОГ: ERRORS (errors: 6, warnings: 19)
```

`… --json`

```json
{
  "verdict": "ERRORS",
  "exit_code": 1,
  "counts": {
    "errors": 6,
    "warnings": 19
  },
  "days": 7,
  "generated_at": "2026-12-25T04:52:15+00:00",
  "sections": {
    "health": {
      "metrics": {
        "verdict": "ERRORS",
        "errors": 6,
        "warnings": 19,
        "seconds": 0.02
      },
      "tables": {},
      "notes": []
    }
  },
  "problems": [
    {
      "severity": "ERROR",
      "section": "content",
      "code": "broken_poster_id",
      "message": "content.poster_id указывает на несуществующую media",
      "count": 1
    },
    {
      "severity": "ERROR",
      "section": "content",
      "code": "duplicate_kodik_id",
      "message": "дубли kodik_id в пределах type",
      "count": 1
    },
    {
      "severity": "ERROR",
      "section": "seasons",
      "code": "duplicate_seasons",
      "message": "дубли сезонов (чинит fix-seasons)",
      "count": 1
    },
    {
      "severity": "ERROR",
      "section": "media",
      "code": "media_without_object",
      "message": "записи media без файла в бакете",
      "count": 1
    },
    {
      "severity": "ERROR",
      "section": "episodes",
      "code": "orphan_episodes",
      "message": "серии без существующего сезона (episode→season)",
      "count": 1
    },
    {
      "severity": "ERROR",
      "section": "voiceovers",
      "code": "sources_without_voiceover",
      "message": "источники без ссылки на озвучку",
      "count": 1
    },
    {
      "severity": "WARNING",
      "section": "voiceovers",
      "code": "voiceovers_not_synced",
      "message": "озвучки из файла не загружены в БД",
      "count": 42
    },
    {
      "severity": "WARNING",
      "section": "content",
      "code": "no_backdrop_id",
      "message": "тайтлы без backdrop",
      "count": 6
    }
  ]
}
```
