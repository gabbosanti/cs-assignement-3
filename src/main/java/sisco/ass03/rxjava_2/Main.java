package sisco.ass03.rxjava_2;

import io.reactivex.rxjava3.schedulers.Schedulers;
import sisco.ass03.PDFBoxExample;

import javax.swing.*;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;

public class Main {

    // --- Esempio di main di prova (simula lo stream di MyLib) ---
    public static void main(String[] args) {

        Path root = Path.of("").toAbsolutePath().resolve("src").resolve("main").resolve("resources");

        SwingUtilities.invokeLater(() -> {
            InventoryGUI gui = new InventoryGUI(root);
            gui.setVisible(true);

            // Esempio di gestione dei comandi tramite BehaviorSubject
            gui.getCommandStream()
                    .observeOn(Schedulers.computation())
                    .subscribe(//OBSERVER IMPLICITO
                        cmd -> { //reagisco solo ai dati emessi (onNext)
                        InventoryGUI.AppState current = gui.getStateSubject().getValue();
                        if (cmd == InventoryGUI.UserCommand.START_OR_PAUSE) {
                            if (current == InventoryGUI.AppState.IDLE || current == InventoryGUI.AppState.STOPPED) {
                                gui.resetTree();
                                gui.getStateSubject().onNext(InventoryGUI.AppState.RUNNING);
                                // Qui avvierai la sottoscrizione all'Observable di MyLib su Schedulers.io()
                            } else if (current == InventoryGUI.AppState.RUNNING) {
                                gui.getStateSubject().onNext(InventoryGUI.AppState.PAUSED);
                            } else if (current == InventoryGUI.AppState.PAUSED) {
                                gui.getStateSubject().onNext(InventoryGUI.AppState.RUNNING);
                            }
                        } else if (cmd == InventoryGUI.UserCommand.STOP) {
                            gui.getStateSubject().onNext(InventoryGUI.AppState.STOPPED);
                            // Qui chiamerai disposable.dispose() per fermare il processo
                        }
                    });

        });
    }
}
