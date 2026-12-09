"""
Legal Radar -> Compliance Radar (opzione B: mail giornaliera)

Ogni giorno manda una mail con gli atti delle sole fonti ufficiali raccolti dal
Legal Radar nelle ultime ore e con lo stato di sincronizzazione delle fonti.
La mail parte SEMPRE, anche con zero atti: se un giorno manca, vuol dire che
l'esportazione non ha funzionato.

Gira come workflow separato: non modifica sync_worker.py e non scrive nulla
nel database (lo legge soltanto).

Variabili d'ambiente (tutte dai Secrets di GitHub, mai nel codice):
  DB_URL         stringa di connessione PostgreSQL (la stessa di sync_worker.py)
  SMTP_USER      indirizzo Gmail che spedisce la mail
  SMTP_PASSWORD  password per le app di quell'account Gmail (16 caratteri)
  MAIL_TO        destinatario
  HOURS_BACK     facoltativa: quante ore indietro guardare (default 26, cioè un
                 giorno con un margine; per recuperare un periodo lanciare il
                 workflow a mano con un valore più alto, es. 240 = 10 giorni)
  SMTP_HOST / SMTP_PORT  facoltative (default smtp.gmail.com / 465)
"""

import logging
import os
import smtplib
import ssl
import sys
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import formataddr

import psycopg2
import psycopg2.extras

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

# Etichetta fissa nell'oggetto: è quella che l'agente del Compliance Radar cerca.
ETICHETTA = "[CR-FONTI]"

# Usate solo se la tabella sources non ha la colonna tipo_fonte.
PAROLE_FONTI_UFFICIALI = [
    "agcm", "agcom", "arera", "banca d'italia", "cgue", "consob", "edpb",
    "garante", "gazzetta", "ivass", "oam", "cybersicurezza nazionale",
    "eur-lex", "commissione europea",
]

ORE_SYNC_VECCHIA = 48  # oltre questa soglia la sincronizzazione di una fonte è "ferma"


def colonne(cur, tabella: str) -> set:
    cur.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_name = %s",
        (tabella,),
    )
    return {r[0] for r in cur.fetchall()}


def fonti_ufficiali(cur) -> list:
    col = colonne(cur, "sources")
    cur.execute("SELECT * FROM sources")
    fonti = [dict(r) for r in cur.fetchall()]
    if "tipo_fonte" in col:
        return [f for f in fonti if (f.get("tipo_fonte") or "Ufficiale").lower() != "editoriale"]
    return [f for f in fonti
            if any(p in (f.get("nome") or "").lower() for p in PAROLE_FONTI_UFFICIALI)]


def leggi_dati(db_url: str, ore: int):
    conn = psycopg2.connect(db_url, connect_timeout=30)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            fonti = fonti_ufficiali(cur)
            nomi = [f["nome"] for f in fonti if f.get("nome")]
            col_art = colonne(cur, "articles")
            facoltative = [c for c in ("data_pubblicazione", "tipo_atto", "riassunto_ai")
                           if c in col_art]
            campi = ["titolo", "link", "preview", "fonte", "data_scansione"]
            articoli = []
            if nomi:
                cur.execute(
                    f"""
                    SELECT {", ".join(campi + facoltative)}
                    FROM articles
                    WHERE data_scansione >= NOW() - make_interval(hours => %s)
                      AND fonte = ANY(%s)
                    ORDER BY fonte ASC, data_scansione ASC
                    """,
                    (ore, nomi),
                )
                articoli = [dict(r) for r in cur.fetchall()]
            cur.execute("SELECT NOW()")
            adesso_db = cur.fetchone()[0]
            return fonti, articoli, adesso_db
    finally:
        conn.close()


def data(v, con_ora=True) -> str:
    if not v:
        return "n.d."
    if isinstance(v, datetime):
        return v.strftime("%d/%m/%Y %H:%M" if con_ora else "%d/%m/%Y")
    if hasattr(v, "strftime"):
        return v.strftime("%d/%m/%Y")
    return str(v)


def pulisci(s) -> str:
    return " ".join(str(s or "").replace("*", "").split())


def ultima_sync_vecchia(v, adesso) -> bool:
    if not isinstance(v, datetime):
        return True
    a, b = v, adesso
    if a.tzinfo is None and b.tzinfo is not None:
        b = b.replace(tzinfo=None)
    elif a.tzinfo is not None and b.tzinfo is None:
        a = a.replace(tzinfo=None)
    return (b - a) > timedelta(hours=ORE_SYNC_VECCHIA)


def componi(fonti, articoli, adesso, ore):
    oggi = datetime.now(timezone.utc).astimezone().strftime("%d/%m/%Y")
    n = len(articoli)
    oggetto = f"{ETICHETTA} Fonti ufficiali del {oggi} – {n} {'atto' if n == 1 else 'atti'}"

    problemi, ok = [], []
    for f in sorted(fonti, key=lambda x: (x.get("nome") or "").lower()):
        nome = pulisci(f.get("nome"))
        esito = (f.get("ultimo_esito") or "n.d.").lower()
        riga = f"- {nome}: {esito}, ultima sincronizzazione {data(f.get('ultima_sync'))}"
        ferma = ultima_sync_vecchia(f.get("ultima_sync"), adesso)
        if esito != "ok" or ferma:
            msg = pulisci(f.get("ultimo_messaggio"))[:200]
            if ferma:
                riga += f" (ferma da oltre {ORE_SYNC_VECCHIA} ore)"
            problemi.append(riga + (f" – {msg}" if msg else ""))
        else:
            ok.append(nome)

    righe = [
        "Esportazione automatica dal Legal Radar di Luca per il Compliance Radar.",
        f"Contiene solo atti di fonti ufficiali scansionati nelle ultime {ore} ore.",
        "Le voci \"Tipo atto (AI)\" e \"Sintesi (AI)\" sono generate automaticamente:",
        "ogni atto va verificato sulla fonte primaria tramite il link.",
        "",
        "=== STATO DELLE FONTI ===",
    ]
    if problemi:
        righe.append(f"Fonti da controllare a mano ({len(problemi)}):")
        righe += problemi
    else:
        righe.append("Nessuna fonte in errore, vuota o ferma.")
    righe.append(f"Fonti sincronizzate correttamente ({len(ok)}): " + (", ".join(ok) or "nessuna"))
    righe += ["", f"=== ATTI ({len(articoli)}) ==="]

    if not articoli:
        righe.append("Nessun atto nuovo dalle fonti ufficiali in questo periodo.")
    for i, a in enumerate(articoli, 1):
        righe.append(f"{i}. [{pulisci(a['fonte'])}] {pulisci(a['titolo'])}")
        righe.append(f"   Scansione: {data(a['data_scansione'])} · "
                     f"Pubblicazione: {data(a.get('data_pubblicazione'), con_ora=False)}")
        righe.append(f"   Link: {a['link']}")
        estratto = pulisci(a.get("preview"))[:400]
        if estratto:
            righe.append(f"   Estratto: {estratto}")
        tipo, sintesi = pulisci(a.get("tipo_atto")), pulisci(a.get("riassunto_ai"))[:400]
        if tipo:
            righe.append(f"   Tipo atto (AI): {tipo}")
        if sintesi:
            righe.append(f"   Sintesi (AI): {sintesi}")
        righe.append("")

    righe += ["--", "Mail generata da GitHub Actions (legal-radar). Non rispondere."]
    return oggetto, "\n".join(righe)


def invia(oggetto: str, corpo: str) -> None:
    utente = os.environ["SMTP_USER"].strip()
    # Gli spazi copiati con la password per le app (es. "abcd efgh ...") vengono tolti.
    password = "".join(os.environ["SMTP_PASSWORD"].split())
    host = (os.getenv("SMTP_HOST") or "smtp.gmail.com").strip()
    porta_scelta = int(os.getenv("SMTP_PORT") or "0")
    destinatario = os.environ["MAIL_TO"].strip()

    # Diagnosi senza rivelare la password: una password per le app Gmail è fatta
    # di 16 lettere minuscole.
    logging.info("Mittente: ...@%s, server %s", utente.split("@")[-1], host)
    logging.info("Password: %s caratteri, %s",
                 len(password),
                 "solo lettere minuscole" if password.isalpha() and password.islower()
                 else "contiene caratteri diversi da lettere minuscole")

    msg = EmailMessage()
    msg["Subject"] = oggetto
    msg["From"] = formataddr(("Legal Radar – Fonti ufficiali", utente))
    msg["To"] = destinatario
    msg.set_content(corpo)

    # Se la porta non è indicata prova 465 (SSL) e, se il server chiude, 587 (STARTTLS).
    # Per ogni porta prova prima il metodo di accesso standard e poi AUTH LOGIN.
    porte = [porta_scelta] if porta_scelta else [465, 587]
    tentativi = [(p, m) for p in porte for m in ("standard", "LOGIN")]
    ultimo_errore = None
    for porta, metodo in tentativi:
        fase = "connessione"
        try:
            contesto = ssl.create_default_context()
            if porta == 465:
                s = smtplib.SMTP_SSL(host, porta, context=contesto, timeout=60)
                s.ehlo()
            else:
                s = smtplib.SMTP(host, porta, timeout=60)
                s.ehlo()
                if s.has_extn("starttls"):
                    fase = "cifratura"
                    s.starttls(context=contesto)
                    s.ehlo()
            with s:
                logging.info("Porta %s: metodi di accesso offerti dal server: %s",
                             porta, s.esmtp_features.get("auth", "nessuno"))
                if password:
                    fase = f"accesso ({metodo})"
                    if metodo == "LOGIN":
                        s.user, s.password = utente, password
                        s.auth("LOGIN", s.auth_login, initial_response_ok=False)
                    else:
                        s.login(utente, password)
                fase = "invio"
                s.send_message(msg, from_addr=utente, to_addrs=[destinatario])
            logging.info("Invio riuscito su %s:%s (%s)", host, porta, metodo)
            return
        except smtplib.SMTPAuthenticationError as e:
            raise RuntimeError(
                f"Gmail rifiuta l'accesso ({e.smtp_code}): controlla SMTP_USER e la password per le app"
            ) from None
        except Exception as e:  # noqa: BLE001
            ultimo_errore = e
            logging.warning("Porta %s, fase '%s': %s: %s", porta, fase, type(e).__name__, e)
            try:
                s.close()
            except Exception:  # noqa: BLE001
                pass
    raise RuntimeError(f"invio non riuscito su tutte le porte ({ultimo_errore})")


def main() -> None:
    mancanti = [n for n in ("DB_URL", "SMTP_USER", "SMTP_PASSWORD", "MAIL_TO")
                if not os.getenv(n)]
    if mancanti:
        logging.error("Secrets mancanti: %s", ", ".join(mancanti))
        sys.exit(1)

    ore = int(os.getenv("HOURS_BACK") or "26")
    fonti, articoli, adesso = leggi_dati(os.environ["DB_URL"], ore)
    logging.info("Fonti ufficiali: %s. Atti nelle ultime %s ore: %s", len(fonti), ore, len(articoli))

    oggetto, corpo = componi(fonti, articoli, adesso, ore)
    invia(oggetto, corpo)
    logging.info("Mail inviata: %s", oggetto)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        logging.error("Invio non riuscito: %s", e)
        sys.exit(1)
