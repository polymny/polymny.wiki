# À propos de l'utilisation des WebSockets dans Polymny

## Communication serveur vers client.

Dans les architectures HTTP classiques, le client envoie une requête à un
serveur, et le serveur envoie une réponse au client. Dans la specification
HTTP, il n'y a donc aucun moyen pour le serveur de spontanément contacter le
client : le client doit nécessairement envoyer une requête au serveur pour que
le serveur puisse lui envoyer de l'information.

Pour remédier à ce problème, il y a eu plusieurs techniques et technologies.

### La méthode dégueu des années 80

Le client envoie des requêtes au serveur toutes les 10 secondes, et si le
serveur a quelque chose à dire, il le dit. On pourrait faire ca en elm, envoyer
des XHR dans un `setInterval` mais c'est dégueu, ça spamme le serveur et c'est
nul (les gens qui ont codé le chat moodle, si vous nous entendez).

### La méthode un peu moins dégueu : le Server Sent Event

Le principe, c'est que le client ouvre une requête HTTP avec un timeout super
long, et le serveur la maintient ouverte jusqu'à ce qu'il ait besoin d'envoyer
une notification au client, auquel cas il répond et le client envoie une
nouvelle requête pour une future notification. Ça s'appelle les [Server Sent
Events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events/Using_server-sent_events)
et c'est plutôt cool, mais Rocket (pour ceux qui connaissent pas, c'est la
librairie qu'on utilise pour écrire le serveur) supporte pas les Server Sent
Events, et j'suis pas hyper à l'aise à l'idée de coder moi-même ce mécanisme à
la main...

### Les Websockets

Les websockets, c'est un peu le truc ultime. Non seulement, le serveur peut
contacter spontanément le client, mais en plus le client peut envoyer des
messages au serveur de manière plus légère (je crois ?) qu'en passant par une
requête HTTP. Le problème, c'est que rocket ne supporte pas non plus les web
sockets, et c'est la que le fun commence.

## La solution que j'ai implémenté.

### `Arc<Mutex<HashMap<i32, WebSocket<TcpStream>>>>`

L'idée, c'est d'avoir un serveur HTTP qui gère les requêtes HTTP écrit en
Rocket, et un autre serveur, dans le même programme que le serveur HTTP, qui va
s'occuper des websockets. Du coup, le serveur HTTP s'occupe de tout le bordel
qu'on a déjà codé, et le serveur websockets laisse les clients se connecter et
gère les notifications. Le truc c'est que c'est le serveur HTTP qui doit
envoyer les notifications, et du coup, il faut que les deux serveurs (qui
tournent sur des threads différents) communiquent. Pour ça, j'utilise une
mémoire partagée. Là, on est bien content d'être en Rust, puisque tous les bugs
random qui peuvent arriver quand on fait des systèmes concurrents (data race,
lecture et écriture simultanée, etc...) déclenchent nécessairement des erreurs
de compilation (jsui mové en systèm concuran é g oublié mé cour).

Du coup, j'ai défini un type

```rust
pub struct WebSockets(Arc<Mutex<HashMap<i32, WebSocket<TcpStream>>>>);
```

En gros, `WebSocket<TcpStream>`, c'est le truc qui me permet de recevoir et
d'envoyer des messages sur des websockets. Je les range dans une
`HashMap<i32, WebSocket<TcpStream>>` qui me permet d'associer les id des users
aux sockets adéquats.

Ensuite, il reste `Arc<Mutex<_>>`.
[`Arc`](https://doc.rust-lang.org/std/sync/struct.Arc.html) *(Atomically
Reference Counted shared pointer)*, c'est un pointeur qui est fait pour être
partagé. À l'exécution du programme, il y a un entier qui compte le nombre de
référence, quand l'`Arc` est cloné, le compteur incrémente, et quand un `Arc`
est détruit le compteur décrémente. Quand le compteur atteint 0, la mémoire est
libérée (du coup faut pas avoir de cycle de `Arc` parce que sinon ça fait une
fuite mémoire, mais de toute façon à moins de coder en Java, y'a quasiment
jamais de cycle de pointeurs).

Et ensuite, y'a le problème de la mutabilité. `Arc<T>` est pas mutable (parce
que potentiellement, plusieurs threads pourraient vouloir le muter en même
temps). Pour régler ce problème, en Rust, y'a ce qu'on appelle l'*interior
mutability*. J'suis pas hyper clair sur ce que ça veut dire, mais en gros, le
`Arc<T>` sera pas muté, mais le `T` oui pourvu qu'il respecte certaines règles
(tout ça, c'est vérifié à la compilation). Vu qu'on a besoin de muter notre
`HashMap`, on va utiliser un `Mutex` qui garantit que les deux threads
modifient pas notre `HashMap` en même temps.

Ensuite, je nomme ce type `WebSockets` parce qu'il est long à écrire et qu'on
va avoir besoin de l'écrire souvent.

Le serveur websocket va avoir une copie de ce pointeur, et attends les
connexions, authentifie les gens, et les rajoute à la HashMap.

De l'autre côté, le serveur HTTP peut accéder à ce pointeur via un fairing
(explications après) et donc retrouver le websocket correspondant à un user,
pour lui envoyer des notifications.

### Le fairing

Les fairings, en Rocket, c'est des infos qu'on peut calculer pour traiter les
requêtes. Du coup on a un fairing qui correspond à ce fameux type `WebSockets`,
et si d'habitude, on avait une route comme ça :

```rust
#[get("/")]
pub fn route() {
    // Do stuff
}
```

on peut maintenant écrire ça :

```rust
#[get("/")]
pub fn route(sockets: State<WebSockets>) {
    // Do more stuff
    // Use sockets to send notifications
}
```

### Les notifications côté serveur

Dans la dernière migration, j'ai rajouté une table `notifications` :

```sql
CREATE TYPE notification_style AS ENUM ('info', 'warning', 'error');

CREATE TABLE notifications (
    id SERIAL PRIMARY KEY,
    user_id INT NOT NULL REFERENCES users (id),
    title VARCHAR NOT NULL,
    content VARCHAR NOT NULL,
    style notification_style NOT NULL,
    read BOOLEAN NOT NULL DEFAULT false
)
```

J'ai l'impression que c'est important que les notifications soient stockées en
base de données, parce que si quelqu'un démarre une tâche et qu'il se barre et
que la tâche termine pendant qu'il est pas là, le socket est fermé et du coup,
pas de notifs. Au moins en la stockant en base de données, on sait qu'on sera
capable de la récupérer quand le client se connectera.

Voici un exemple réel d'envoi de notification :

```rust
/// The route to publish a video.
#[post("/capsule/<id>/publication")]
pub fn capsule_publication(
    config: State<Config>,
    db: Database,
    user: User,
    id: i32,
    socks: State<WebSockets>,
) -> Result<()> {

    // Lancer tous les scripts permettant la publication d'une vidéo (long)


    // On récupère la HashMap depuis le fairing.
    let socks = socks.inner();

    // On essaie de lock le mutex.
    if let Some(mut socks) = socks.lock() {

        // On envoie une notification à l'utilisateur.
        // Cette ligne enregistre la notification en base de données, et envoie
        // une notification sur le websocket si le client est connecté.
        user.notify(
            // Le websocket si l'utilisateur est connecté, None sinon
            socks.get_mut(&user.id),
            NotificationStyle::Info,
            "Publication terminée !",
            &format!("La capsule {} est publiée.", capsule.name),
            &db,
        )?;
    }

```

Donc voilà, c'est relativement simple à utiliser, et ça marche assez bien. Ça a
notamment l'avantage (par rapport à la première version des notifications) qui
si tu raffraichis la page, tu réouvres le websocket et tu reçois quand même la
notif.

> **TODO**: Pour l'instant, le type c'est `HasHmap<i32, WebSocket<TcpStream>>`, donc un
> socket par user. En particulier, si deux onglets sont ouverts, seul le dernier
> recevra la notif sur le socket. Pour fixer le problème, on pourrait changer le type en
>
> ```rust
> pub struct WebSockets(Arc<Mutex<HashMap<i32, Vec<WebSocket<TcpStream>>>>>);
> ```
>
> Ouais ! Toujours plus compliqué !

### Les notifications côté client

Côté client, j'ai fait un type `Notifcation` qui mimique le type côté serveur,
avec un petit `Json.Decoder`. Dans la session, j'ai rajouté une `List
Notifcation`, et le serveur envoie les notifs dans la session à la connexion,
puis les nouvelles notifs par le websocket. Pas grand chose à dire du coup,
j'ai mis un booléen dans `Core.Global` pour dire si le panneau de notifications
doit être ouvert ou pas. J'aurais pu le mettre dans session, ça aurait
probablement été plus simple, *but it just feels wrong*.

## Todos
  - support de plusieurs sockets, 
  - fermer les sockets quand les clients se déconnectent