package sisco.ass03.rxjava_2;

import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.schedulers.Schedulers;

import javax.swing.*;
import java.nio.file.Path;

public class Main {


    // --- Esempio di main di prova (simula lo stream di MyLib) ---
    public static void main(String[] args) {

        final Disposable[] currentScan = new Disposable[1];

        Path root = Path.of("").toAbsolutePath().resolve("src").resolve("main").resolve("resources");

        SwingUtilities.invokeLater(() -> {
            InventoryGUI gui = new InventoryGUI(root);
            gui.setVisible(true);

            // Esempio di gestione dei comandi tramite BehaviorSubject
            gui.getCommandStream()
                    .observeOn(Schedulers.computation())
                    .subscribe(//OBSERVER IMPLICITO
                        cmd -> { //reagisco solo ai dati emessi (onNext)
                        AppState current = gui.getStateSubject().getValue();
                        if (cmd == UserCommand.START_OR_PAUSE) {
                            if (current == AppState.IDLE || current == AppState.STOPPED) {
                                gui.resetTree();
                                gui.getStateSubject().onNext(AppState.RUNNING);
                                // Qui avvierai la sottoscrizione all'Observable di MyLib su Schedulers.io()
                                // Avvio dello stream reattivo sul pool I/O
                                currentScan[0] = MyLib.getPdfInventoryStream(root)
                                        .subscribeOn(Schedulers.io())
                                        .subscribe(
                                                pdf -> gui.addPdfToTree(pdf), // onNext: aggiorna l'albero live
                                                err -> System.err.println("Errore: " + err.getMessage()), //onError
                                                () -> gui.getStateSubject().onNext(AppState.IDLE) // onComplete: scansione finita
                                        );

                            } else if (current == AppState.RUNNING) {
                                gui.getStateSubject().onNext(AppState.PAUSED);
                            } else if (current == AppState.PAUSED) {
                                gui.getStateSubject().onNext(AppState.RUNNING);
                            }
                        } else if (cmd == UserCommand.STOP) {
                            gui.getStateSubject().onNext(AppState.STOPPED);
                            // Qui chiamerai disposable.dispose() per fermare il processo
                            if (currentScan[0] != null && !currentScan[0].isDisposed()) {
                                currentScan[0].dispose(); // Ferma immediatamente la scansione
                            }
                        }
                    });

        });
    }
}
