import java.net.*;
import java.io.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * ╔══════════════════════════════════════════════════════════════╗
 * ║           TP — Chat Multi-Clients · Serveur Java            ║
 * ╠══════════════════════════════════════════════════════════════╣
 * ║  Complétez les parties marquées TODO en suivant les         ║
 * ║  indications. Ne modifiez pas les signatures de méthodes.   ║
 * ╚══════════════════════════════════════════════════════════════╝
 *
 * Protocole texte (ligne par ligne, UTF-8) :
 *  Client → Serveur :  <pseudo>  |  <message>  |  /quit  |  /list  |  /whisper <p> <m>
 *  Serveur → Client :  "Entrez votre pseudo : "  |  "BIENVENUE <pseudo>"
 *                      "[Serveur] ..."  |  "[pseudo] message"
 *                      "[Privé de pseudo] msg"  |  "LISTE: a,b,c"  |  "ERREUR: ..."
 */
public class ChatServer {

    private static final int PORT = 12345;
    private static final int MAX_HISTORY = 50;

    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 1 — Structure de données partagée
    // ─────────────────────────────────────────────────────────────────
    // Q1a) Déclarez la liste des clients connectés.
    //      CONTRAINTE : elle doit être thread-safe en lecture (itération
    //      pour le broadcast) ET en écriture (add/remove depuis plusieurs threads).
    //      → Utilisez CopyOnWriteArrayList<ClientHandler>
    //
    //
    static final List<ClientHandler> clients =  new CopyOnWriteArrayList<>();;

    // Q1b) Déclarez la structure pour l'historique des N derniers messages.
    //      Elle sera manipulée dans des blocs synchronized donc pas besoin
    //      qu'elle soit intrinsèquement thread-safe.
    //      → Utilisez LinkedList<String>
    //
    //
    static final LinkedList<String> history = new LinkedList<>();

    // Q1c) Déclarez le pool de threads qui gérera les ClientHandler.
    //      → Utilisez Executors.newCachedThreadPool()
    //      (crée des threads à la demande, les réutilise, pas de limite fixe)
    //
    //
    private static final ExecutorService threadPool = Executors.newCachedThreadPool();


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 2 — Point d'entrée du serveur
    // ─────────────────────────────────────────────────────────────────
    public static void main(String[] args) {

        // Q2a) Ajoutez un shutdown hook pour fermer proprement le serveur sur Ctrl+C.
        //      Le hook doit : broadcaster "[Serveur] Le serveur s'arrête.", null)
        //                     appeler threadPool.shutdown()
        //                     attendre 5s avec threadPool.awaitTermination(5, TimeUnit.SECONDS)
        //

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n[Serveur] Arrêt en cours...");
            broadcast("[Serveur] Le serveur s'arrête.", null);
            threadPool.shutdown();
            try {
                threadPool.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {}
        }));

        // Q2b) Créez le ServerSocket sur PORT dans un try-with-resources.
        //      Activez setReuseAddress(true) pour ne pas bloquer au redémarrage rapide.
        //      Affichez la bannière de démarrage.
        //

        try (ServerSocket serverSocket = new ServerSocket(PORT) ) {

            serverSocket.setReuseAddress( true );
            System.out.println("╔══════════════════════════════════╗");
            System.out.println("║   ChatServer démarré — port " + PORT + "  ║");
            System.out.println("╚══════════════════════════════════╝");

            // Q2c) Boucle d'acceptation infinie.
            //      Pour chaque connexion entrante :
            //        1. Accepter le socket client (méthode bloquante)
            //        2. Afficher l'adresse IP et le port du client
            //        3. Créer un ClientHandler, l'ajouter à clients
            //        4. Le soumettre au threadPool (pas new Thread().start() !)
            //
            // TODO — boucle while + accept + soumission au pool
            while (!Thread.currentThread().isInterrupted()) {
                // Bloque tant qu'un nouveau client ne se connecte pas
                Socket clientSocket = serverSocket.accept();

                System.out.println("[+] Nouvelle connexion depuis "
                        + clientSocket.getInetAddress().getHostAddress()
                        + ":" + clientSocket.getPort());

                ClientHandler handler = new ClientHandler( clientSocket );
                /* ajouter le nouveau handler du nouveau client à clients */
                clients.add( handler );
                /* soumettre (ajoute) handler au threadPool */
                threadPool.submit( handler );
            }

        } catch (IOException e) {
            if (!e.getMessage().contains("Socket closed")) {
                System.err.println("[Erreur] Serveur : " + e.getMessage());
            }
        }
    }


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 3 — Broadcast synchronisé
    // ─────────────────────────────────────────────────────────────────
    /**
     * Q3) Implémentez broadcast().
     *     Elle doit :
     *       - Appeler addToHistory(message)
     *       - Itérer sur clients et appeler sendMessage() sur chaque client
     *         QUI N'EST PAS l'expéditeur ET qui est authentifié (isAuthenticated())
     *       - Afficher "[Broadcast] " + message dans System.out
     *
     *     CONTRAINTE : la méthode doit être synchronized.
     *     Pourquoi ? Plusieurs threads (ClientHandler) peuvent appeler broadcast()
     *     simultanément. Sans synchronisation, les écritures sur les sockets
     *     de différents clients s'entrelacent → messages corrompus.
     *
     * @param message  Le message à diffuser
     * @param sender   L'expéditeur à exclure (null = message système → tous reçoivent)
     */
    public static synchronized void broadcast(String message, ClientHandler sender) {
         addToHistory(message);
         for (ClientHandler client : clients) {
             if ( client != sender && client.isAuthenticated() ) {
                 client.sendMessage(message);
             }
         }
         System.out.println("[Broadcast] " + message);
    }


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 4 — Gestion de l'historique
    // ─────────────────────────────────────────────────────────────────
    /**
     * Q4) Implémentez addToHistory().
     *     - Ajoute message à la fin de history (addLast)
     *     - Si history.size() > MAX_HISTORY, supprime le plus ancien (removeFirst)
     *
     *     Méthode synchronized car appelée depuis broadcast() qui est déjà
     *     synchronized sur ChatServer.class → pas de double lock, c'est réentrant.
     */
    static synchronized void addToHistory(String message) {
        history.addLast(message);
        if (history.size() > MAX_HISTORY) {
            history.removeFirst();
        }
    }


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 5 — Utilitaires de recherche
    // ─────────────────────────────────────────────────────────────────
    /**
     * Q5a) Implémentez isNicknameTaken().
     *      Parcourez clients, retournez true si un client authentifié
     *      a le même pseudo (comparaison insensible à la casse : equalsIgnoreCase).
     *      Méthode synchronized pour éviter les race conditions pendant l'auth.
     */
    public static synchronized boolean isNicknameTaken(String nickname) {
        for (ClientHandler client : clients) {
            if ( client.isAuthenticated() && nickname.equalsIgnoreCase(client.getNickname() )) {
                return true;
            }
        }

        return false;
    }

    /**
     * Q5b) Implémentez findByNickname().
     *      Retourne le ClientHandler dont le pseudo correspond, ou null.
     *      (utilisé par /whisper)
     */
    public static ClientHandler findByNickname(String nickname) {
        for (ClientHandler client : clients) {
            if ( client.isAuthenticated() && nickname.equalsIgnoreCase(client.getNickname() )) {
                return client;
            }
        }
        return null;
    }
}


// ═══════════════════════════════════════════════════════════════════════
//  ClientHandler — une instance par client, exécutée dans son thread
// ═══════════════════════════════════════════════════════════════════════

/**
 * Gère le cycle de vie complet d'un client connecté :
 *   1. Authentification (pseudo)     → authenticate()
 *   2. Envoi de l'historique         → sendHistory()
 *   3. Boucle de messagerie          → run() + handleCommand()
 *   4. Nettoyage                     → cleanup()
 */
class ClientHandler implements Runnable {

    private final Socket socket;
    private BufferedReader in;
    private PrintWriter out;
    private String nickname;
    private boolean authenticated = false;

    public ClientHandler(Socket socket) {
        this.socket = socket;
    }

    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 6 — Méthode run() : cycle de vie principal
    // ─────────────────────────────────────────────────────────────────
    @Override
    public void run() {
        try {
            // Q6a) Initialisez les flux I/O du socket en UTF-8.
            //      in  = BufferedReader(InputStreamReader(socket.getInputStream(), "UTF-8"))
            //      out = PrintWriter(OutputStreamWriter(socket.getOutputStream(), "UTF-8"), true)
            //      Le second paramètre 'true' de PrintWriter active l'autoFlush :
            //      chaque println() envoie immédiatement sans rester en buffer.
            //
            in  = new BufferedReader(new InputStreamReader(socket.getInputStream(), "UTF-8"));
            out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), "UTF-8"),true);

            // Q6b) Phase d'authentification.
            //      Si authenticate() retourne false, sortir de run() immédiatement.
            //
            if (!authenticate()) { return; }

            // Q6c) Envoyer l'historique au client nouvellement connecté.
            //
            sendHistory();

            // Q6d) Boucle de messagerie principale.
            //      Lire ligne par ligne avec in.readLine().
            //      Si null → client déconnecté proprement → sortir de la boucle.
            //      Si vide → ignorer.
            //      Si commence par "/" → handleCommand(line).
            //      Sinon → broadcast("[" + nickname + "] " + line, this).
            //
            // TODO — boucle while
            String line;
            while ((line = in.readLine() ) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;

                // Les commandes commencent pas "/"
                if ( line.startsWith("/") ) {
                    handleCommand(line);
                } else {
                    ChatServer.broadcast( "[" + nickname + "] " + line, this );
                }
            }

        } catch (SocketException e) {
            // Déconnexion brutale (Ctrl+C côté client, crash réseau)
            System.out.println("[-] " + (nickname != null ? nickname : "inconnu")
                    + " déconnecté brutalement");
        } catch (IOException e) {
            System.err.println("[Erreur IO] " + e.getMessage());
        } finally {
            // Q6e) Le bloc finally est TOUJOURS exécuté, même en cas d'exception.
            //      Appelez cleanup() ici.
            cleanup();
        }
    }


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 7 — Authentification par pseudo
    // ─────────────────────────────────────────────────────────────────
    /**
     * Q7) Implémentez authenticate().
     *
     *     Algorithme (max 5 tentatives) :
     *       boucle :
     *         out.print("Entrez votre pseudo : ")  +  out.flush()
     *         nick = in.readLine()
     *         si null → return false  (client parti pendant l'auth)
     *         si vide                 → erreur "ERREUR: Le pseudo ne peut pas être vide."
     *         si longueur > 20        → erreur "ERREUR: Pseudo trop long (max 20 caractères)."
     *         si invalide*            → erreur "ERREUR: Pseudo invalide (alphanumérique, _ et - seulement)."
     *         si déjà pris**          → erreur "ERREUR: Le pseudo '...' est déjà utilisé."
     *         sinon : stocker nickname, authenticated=true,
     *                 sendMessage("BIENVENUE " + nickname)
     *                 ChatServer.broadcast("[Serveur] " + nickname + " a rejoint le chat !", this)
     *                 return true
     *       après 5 échecs → sendMessage("ERREUR: Trop de tentatives. Déconnexion.") + return false
     *
     *     *  Validez avec : nick.matches("[a-zA-Z0-9_\\-]+")
     *     ** Utilisez : ChatServer.isNicknameTaken(nick)
     */
    private boolean authenticate() throws IOException {
        int attempts = 0;
        while (attempts < 5) {
            out.print("Entrez votre pseudo : ");
            out.flush();

            String nick = in.readLine();
            if (nick == null) return false;
            nick = nick.trim();

            // TODO : validations (vide, longueur, format, unicité)
            // Pour chaque cas invalide : sendMessage("ERREUR: ..."); attempts++; continue;
            if (nick.isEmpty())       {
                sendMessage("ERREUR: Nickname vide !");
                attempts++;
                continue;
            }
            if (nick.length() > 20)   {
                sendMessage("ERREUR: Nickname trop long (20 caractere max)");
                attempts++;
                continue;
            }
            if (!nick.matches("[a-zA-Z0-9_\\-]+")) {
                sendMessage("ERREUR: Mauvais format");
                attempts++;
                continue;
            }
            if (ChatServer.isNicknameTaken(nick)) {
                sendMessage("ERREUR: Nickname deja pris");
                attempts++;
                continue;
            }

            // TODO : si tout est OK →
            this.nickname = nick;
            this.authenticated = true;
            sendMessage("BIENVENUE " + nickname);
            System.out.println("[Auth] " + nickname + " authentifié");
            ChatServer.broadcast("[Serveur] " + nickname + " a rejoint le chat !", this);
            return true;


        }
        sendMessage("ERREUR: Trop de tentatives. Déconnexion.");
        return false;
    }


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 8 — Envoi de l'historique
    // ─────────────────────────────────────────────────────────────────
    /**
     * Q8) Implémentez sendHistory().
     *     Dans un bloc synchronized(ChatServer.history) :
     *       Si history n'est pas vide :
     *         sendMessage("[Serveur] --- Historique des N derniers messages ---")
     *         pour chaque msg dans history → sendMessage("[Historique] " + msg)
     *         sendMessage("[Serveur] --- Fin de l'historique ---")
     */
    private void sendHistory() {
        synchronized (ChatServer.history) {
            if (!ChatServer.history.isEmpty()) {
                sendMessage("[Serveur] --- Historique des derniers messages ---");
                for (String msg : ChatServer.history) {
                    sendMessage("[Historique] " + msg);
                }
                sendMessage("[Serveur] --- Fin de l'historique ---");
            }
        }

    }


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 9 — Gestion des commandes
    // ─────────────────────────────────────────────────────────────────
    /**
     * Q9) Implémentez handleCommand().
     *     Parsez command avec : String[] parts = command.split(" ", 3)
     *     String cmd = parts[0].toLowerCase()
     *
     *     Switch sur cmd :
     *
     *       "/quit"   → fermer le socket : try { socket.close(); } catch (IOException e) {}
     *                   (cela causera null dans readLine() → sortie de la boucle → cleanup)
     *
     *       "/list"   → construire la liste des pseudos authentifiés,
     *                   sendMessage("LISTE: " + String.join(", ", names)
     *                               + " (" + names.size() + " connecté(s))")
     *
     *       "/whisper" (ou "/w")
     *                 → vérifier parts.length >= 3, sinon erreur usage
     *                   targetNick = parts[1], privateMsg = parts[2]
     *                   target = ChatServer.findByNickname(targetNick)
     *                   si null   → "ERREUR: Pseudo '...' introuvable."
     *                   si ==this → "ERREUR: Vous ne pouvez pas vous envoyer un whisper."
     *                   sinon     → target.sendMessage("[Privé de " + nickname + "] " + privateMsg)
     *                               sendMessage("[Privé vers " + targetNick + "] " + privateMsg)
     *
     *       "/help"   → sendMessage("Commandes disponibles: /quit, /list, /whisper <pseudo> <msg>, /help")
     *
     *       default   → sendMessage("ERREUR: Commande inconnue '...' . Tapez /help.")
     */
    private void handleCommand(String command) {
        String[] parts = command.split(" ", 3);
        String cmd = parts[0].toLowerCase();

        switch (cmd) {
            case "/quit":
                try {
                    socket.close();
                } catch (IOException e) {}
                break;

            case "/list":
                List<String> names = new ArrayList<>();
                for (ClientHandler client : ChatServer.clients) {
                    names.add(client.getNickname());
                }
                sendMessage("LISTE: " + String.join(", ", names) + " (" + names.size() + " connecté(s))");
                break;

            case "/whisper":
            case "/w":
                if ( parts.length >= 3 ) {
                    String targetNick = parts[1];
                    String privateMsg = parts[2];
                    ClientHandler target = ChatServer.findByNickname(targetNick);
                    if ( target != null && target != this ) {
                        target.sendMessage(privateMsg);
                    }
                } else
                {
                    sendMessage("ERREUR: Mauvaise syntaxe pour /whisper, /help");
                }
                break;

            case "/help":
                sendMessage("Commandes disponibles: /quit, /list, /whisper <pseudo> <msg>, /help");
                break;

            default:
                sendMessage("ERREUR: Commande inconnue '...' . Tapez /help.");
        }
    }


    // ─────────────────────────────────────────────────────────────────
    // ÉTAPE 10 — sendMessage et cleanup
    // ─────────────────────────────────────────────────────────────────
    /**
     * Q10a) Implémentez sendMessage().
     *       Condition : out != null ET socket non fermé (!socket.isClosed())
     *       Alors : out.println(message)
     *       (Thread-safe grâce au autoFlush et au fait que PrintWriter.println est synchronized)
     */
    public void sendMessage(String message) {
        if (out != null && !socket.isClosed()) {
            out.println(message);
            out.flush();
        }
    }

    /**
     * Q10b) Implémentez cleanup().
     *       - Retirer this de ChatServer.clients
     *       - Si authentifié ET nickname non null :
     *           ChatServer.broadcast("[Serveur] " + nickname + " a quitté le chat.", this)
     *           System.out.println("[-] " + nickname + " déconnecté. "
     *                              + ChatServer.clients.size() + " client(s) restant(s).")
     *       - Fermer le socket si pas déjà fermé :
     *           try { if (!socket.isClosed()) socket.close(); } catch (IOException e) {}
     *
     *       IMPORTANT : cleanup() est dans le finally de run() → toujours exécuté.
     *       Ne jamais laisser un client zombie dans la liste.
     */
    private void cleanup() {
        ChatServer.clients.remove(this);
        if ( this.authenticated && this.nickname != null ) {
            ChatServer.broadcast("[Serveur] " + nickname + " a quitté le chat.", this);
            System.out.println(nickname + " a quitté le chat.");
        }
        try {
            if (!socket.isClosed()) socket.close(); }
        catch (IOException e) {}
    }

    // Accesseurs — NE PAS MODIFIER
    public String getNickname()      { return nickname;      }
    public boolean isAuthenticated() { return authenticated; }

    @Override
    public String toString() {
        return "ClientHandler{" + nickname + "@" + socket.getInetAddress().getHostAddress() + "}";
    }
}
