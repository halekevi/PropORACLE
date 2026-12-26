# WO backfill participation audit

Pulled at **2026-11-04T12:01:57Z**

Fake zeros found and reverted: **0**
Remaining filled rows with actual=0 and **no** PT evidence: **0** (must be 0) → PASS

## NHL
- Kept with PT: **163** · Reverted (no PT): **0**
- Fake zeros reverted: 0 · actual=0 with PT (kept): 98 · remaining zero-without-PT: **0**

### Sample (up to 10 filled rows vs ESPN)

- Clayton Keller | shots_on_goal | date=2026-10-20 | actual=1.0 | result=MISS | pt=19.05 | espn={'toi': 19.05, 'shots_on_goal': 1.0, 'goals': 1.0, 'assists': 1.0, 'team': 'UTA'}
- Dylan Guenther | shots_on_goal | date=2026-10-20 | actual=2.0 | result=MISS | pt=15.8 | espn={'toi': 15.8, 'shots_on_goal': 2.0, 'goals': 0.0, 'assists': 0.0, 'team': 'UTA'}
- Jason Robertson | shots_on_goal | date=2026-10-24 | actual=3.0 | result=MISS | pt=18.966666666666665 | espn={'toi': 18.966666666666665, 'shots_on_goal': 3.0, 'goals': 2.0, 'assists': 0.0, 'team': 'DAL'}
- Erik Haula | goals | date=2026-10-20 | actual=0.0 | result=MISS | pt=16.816666666666666 | espn={'toi': 16.816666666666666, 'shots_on_goal': 1.0, 'goals': 0.0, 'assists': 1.0, 'team': 'LA'}
- Justin Hryckowian | goals | date=2026-10-24 | actual=1.0 | result=HIT | pt=13.9 | espn={'toi': 13.9, 'shots_on_goal': 2.0, 'goals': 1.0, 'assists': 0.0, 'team': 'DAL'}
- Steven Stamkos | goals | date=2026-10-20 | actual=0.0 | result=MISS | pt=14.066666666666666 | espn={'toi': 14.066666666666666, 'shots_on_goal': 2.0, 'goals': 0.0, 'assists': 0.0, 'team': 'NSH'}
- Sam Bennett | goals | date=2026-10-20 | actual=0.0 | result=MISS | pt=16.916666666666668 | espn={'toi': 16.916666666666668, 'shots_on_goal': 2.0, 'goals': 0.0, 'assists': 0.0, 'team': 'FLA'}
- J.T. Compher | goals | date=2026-10-20 | actual=0.0 | result=MISS | pt=13.333333333333334 | espn={'toi': 13.333333333333334, 'shots_on_goal': 1.0, 'goals': 0.0, 'assists': 1.0, 'team': 'DET'}
- Wyatt Johnston | shots_on_goal | date=2026-10-24 | actual=2.0 | result=MISS | pt=20.25 | espn={'toi': 20.25, 'shots_on_goal': 2.0, 'goals': 1.0, 'assists': 1.0, 'team': 'DAL'}
- Luke Evangelista | goals | date=2026-10-20 | actual=1.0 | result=HIT | pt=16.9 | espn={'toi': 16.9, 'shots_on_goal': 6.0, 'goals': 1.0, 'assists': 1.0, 'team': 'NJ'}

## SOCCER
- Kept with PT: **305** · Reverted (no PT): **0**
- Fake zeros reverted: 0 · actual=0 with PT (kept): 168 · remaining zero-without-PT: **0**

### Sample (up to 10 filled rows vs ESPN)

- Luis Ingolotti | goalie saves | date=2026-08-03 | actual=1.0 | result=HIT | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 0.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}
- Óscar Cortés | shots on target | date=2026-08-03 | actual=0.0 | result=MISS | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 2.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}
- Juan Ignacio Saborido | shots | date=2026-08-03 | actual=3.0 | result=HIT | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 3.0, 'sog': 1.0, 'g': 0.0, 'a': 0.0}
- Aníbal Moreno | shots on target | date=2026-07-29 | actual=1.0 | result=HIT | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 1.0, 'sog': 1.0, 'g': 0.0, 'a': 0.0}
- Horacio Tijanovich | shots on target | date=2026-08-03 | actual=0.0 | result=MISS | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 1.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}
- Guilherme Arana | shots on target | date=2026-07-29 | actual=0.0 | result=MISS | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 0.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}
- Alexis Cuello | shots | date=2026-08-03 | actual=3.0 | result=HIT | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 3.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}
- Leandro Díaz | shots | date=2026-08-03 | actual=2.0 | result=MISS | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 2.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}
- Iván Marcone | goals | date=2026-08-03 | actual=0.0 | result=MISS | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 0.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}
- Lucas Carrizo | shots on target | date=2026-08-03 | actual=0.0 | result=MISS | pt=90.0 | espn={'minutes_played': 90.0, 'minutes': None, 'sh': 0.0, 'sog': 0.0, 'g': 0.0, 'a': 0.0}

## NFL
- Kept with PT: **151** · Reverted (no PT): **0**
- Fake zeros reverted: 0 · actual=0 with PT (kept): 40 · remaining zero-without-PT: **0**

### Sample (up to 10 filled rows vs ESPN)

- RJ Harvey | rushing_yards | date=2026-09-27 | actual=6.0 | result=MISS | pt=1.0 | espn={'MIN': 1.0, 'REC': 6.0, 'REC_YDS': 41.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 6.0}
- Adam Trautman | receiving_yards | date=2026-09-27 | actual=0.0 | result=HIT | pt=1.0 | espn={'MIN': 1.0, 'REC': 0.0, 'REC_YDS': 0.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 0.0}
- Jaylen Waddle | receptions | date=2026-09-27 | actual=2.0 | result=MISS | pt=1.0 | espn={'MIN': 1.0, 'REC': 2.0, 'REC_YDS': 10.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 14.0}
- Jaylen Waddle | receiving_yards | date=2026-09-27 | actual=10.0 | result=MISS | pt=1.0 | espn={'MIN': 1.0, 'REC': 2.0, 'REC_YDS': 10.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 14.0}
- Adam Trautman | receptions | date=2026-09-27 | actual=0.0 | result=MISS | pt=1.0 | espn={'MIN': 1.0, 'REC': 0.0, 'REC_YDS': 0.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 0.0}
- Davante Adams | receiving_yards | date=2026-09-27 | actual=137.0 | result=HIT | pt=1.0 | espn={'MIN': 1.0, 'REC': 7.0, 'REC_YDS': 137.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 0.0}
- Terrance Ferguson | receiving_yards | date=2026-09-27 | actual=9.0 | result=MISS | pt=1.0 | espn={'MIN': 1.0, 'REC': 1.0, 'REC_YDS': 9.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 0.0}
- Colby Parkinson | receiving_yards | date=2026-09-27 | actual=0.0 | result=MISS | pt=1.0 | espn={'MIN': 1.0, 'REC': 0.0, 'REC_YDS': 0.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 0.0}
- Evan Engram | receptions | date=2026-09-27 | actual=0.0 | result=HIT | pt=1.0 | espn={'MIN': 1.0, 'REC': 0.0, 'REC_YDS': 0.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 0.0}
- Evan Engram | receiving_yards | date=2026-09-27 | actual=0.0 | result=MISS | pt=1.0 | espn={'MIN': 1.0, 'REC': 0.0, 'REC_YDS': 0.0, 'PASS_YDS': 0.0, 'RUSH_YDS': 0.0}

## TENNIS
- Kept with PT: **798** · Reverted (no PT): **0**
- Fake zeros reverted: 0 · actual=0 with PT (kept): 10 · remaining zero-without-PT: **0**

### Sample (up to 10 filled rows vs ESPN)

- Alexander Bublik | total sets | date=2026-10-20 | actual=2.0 | result=MISS | pt=1.0 | espn={'matches': None, 'games_won': 18.0, 'match_total_games': 36.0, 'aces': None, 'double_faults': None, 'score': None}
- Pablo Carreno Busta | total games won | date=2026-10-20 | actual=13.0 | result=HIT | pt=1.0 | espn={'matches': None, 'games_won': 13.0, 'match_total_games': 28.0, 'aces': None, 'double_faults': None, 'score': None}
- Thiago Agustin Tirante | total games | date=2026-10-20 | actual=30.0 | result=MISS | pt=1.0 | espn={'matches': None, 'games_won': 12.0, 'match_total_games': 30.0, 'aces': None, 'double_faults': None, 'score': None}
- Jaume Munar | total games won | date=2026-10-20 | actual=12.0 | result=MISS | pt=1.0 | espn={'matches': None, 'games_won': 12.0, 'match_total_games': 19.0, 'aces': None, 'double_faults': None, 'score': None}
- Liudmila Samsonova | total sets | date=2026-10-20 | actual=0.0 | result=MISS | pt=1.0 | espn={'matches': None, 'games_won': 6.0, 'match_total_games': 18.0, 'aces': None, 'double_faults': None, 'score': None}
- Tatjana Maria | total games won | date=2026-09-13 | actual=12.0 | result=HIT | pt=1.0 | espn={'matches': None, 'games_won': 12.0, 'match_total_games': 30.0, 'aces': None, 'double_faults': None, 'score': None}
- Giovanni Mpetshi Perricard | total games won | date=2026-10-20 | actual=15.0 | result=MISS | pt=1.0 | espn={'matches': None, 'games_won': 15.0, 'match_total_games': 27.0, 'aces': None, 'double_faults': None, 'score': None}
- Katie Volynets | total games won | date=2026-08-29 | actual=13.0 | result=HIT | pt=1.0 | espn={'matches': None, 'games_won': 13.0, 'match_total_games': 21.0, 'aces': None, 'double_faults': None, 'score': None}
- Adolfo Daniel Vallejo | total games | date=2026-10-20 | actual=26.0 | result=MISS | pt=1.0 | espn={'matches': None, 'games_won': 11.0, 'match_total_games': 26.0, 'aces': None, 'double_faults': None, 'score': None}
- Flavio Cobolli | total games | date=2026-10-20 | actual=18.0 | result=MISS | pt=1.0 | espn={'matches': None, 'games_won': 12.0, 'match_total_games': 18.0, 'aces': None, 'double_faults': None, 'score': None}

## GOLF
- Kept with PT: **56** · Reverted (no PT): **0**
- Fake zeros reverted: 0 · actual=0 with PT (kept): 1 · remaining zero-without-PT: **0**

### Sample (up to 10 filled rows vs ESPN)

- Akshay Bhatia | strokes | date=2026-08-30 | actual=68.0 | result=MISS | pt=1.0 | espn={'rounds': 1.0, 'strokes': 68.0, 'birdies': 3.0}
- Russell Henley | strokes | date=2026-08-30 | actual=68.0 | result=HIT | pt=1.0 | espn={'rounds': 1.0, 'strokes': 68.0, 'birdies': 5.0}
- Robert MacIntyre | birdies or better | date=2026-08-30 | actual=2.0 | result=HIT | pt=1.0 | espn={'rounds': 1.0, 'strokes': 74.0, 'birdies': 2.0}
- Min Woo Lee | birdies or better | date=2026-08-30 | actual=3.0 | result=HIT | pt=1.0 | espn={'rounds': 1.0, 'strokes': 68.0, 'birdies': 3.0}
- Min Woo Lee | strokes | date=2026-08-30 | actual=68.0 | result=PUSH | pt=1.0 | espn={'rounds': 1.0, 'strokes': 68.0, 'birdies': 3.0}
- Jacob Bridgeman | strokes | date=2026-08-30 | actual=68.0 | result=PUSH | pt=1.0 | espn={'rounds': 1.0, 'strokes': 68.0, 'birdies': 6.0}
- Wyndham Clark | strokes | date=2026-08-30 | actual=72.0 | result=HIT | pt=1.0 | espn={'rounds': 1.0, 'strokes': 72.0, 'birdies': 3.0}
- Tommy Fleetwood | birdies or better | date=2026-08-30 | actual=5.0 | result=MISS | pt=1.0 | espn={'rounds': 1.0, 'strokes': 67.0, 'birdies': 5.0}
- Wyndham Clark | birdies or better | date=2026-08-30 | actual=3.0 | result=HIT | pt=1.0 | espn={'rounds': 1.0, 'strokes': 72.0, 'birdies': 3.0}
- Sam Burns | birdies or better | date=2026-08-30 | actual=3.0 | result=HIT | pt=1.0 | espn={'rounds': 1.0, 'strokes': 72.0, 'birdies': 3.0}
