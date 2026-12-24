package sisco.ass03.rxjava_2;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Scheduler;
import io.reactivex.rxjava3.schedulers.Schedulers;
import io.reactivex.rxjava3.subjects.BehaviorSubject;
import io.reactivex.rxjava3.subjects.PublishSubject;

import javax.swing.*;
import java.nio.file.Path;
import java.util.function.UnaryOperator;

public class Main {

    // Solo per la demo: rende visibile il popolamento dell'albero anche con pochi PDF
    private static final long DEMO_INTERVAL_MILLIS = 500;

    // Scheduler che esegue sull'Event Dispatch Thread di Swing
    private static final Scheduler EDT = Schedulers.from(SwingUtilities::invokeLater);

    public static void main(String[] args) {
        Path root = Path.of("").toAbsolutePath().resolve("src").resolve("main").resolve("resources");

        SwingUtilities.invokeLater(() -> {
            InventoryGUI gui = new InventoryGUI(root);
            wire(gui, root);
            gui.setVisible(true);
        });
    }

    /**
     * Collega comandi, stato, scansione e GUI.
     * Tutte le onNext sui subject avvengono sull'EDT, quindi sono serializzate.
     */
    private static void wire(InventoryGUI gui, Path root) {
        BehaviorSubject<AppState> state = BehaviorSubject.createDefault(AppState.IDLE);
        PublishSubject<Boolean> scanFinished = PublishSubject.create();

        // 1. Stato -> GUI
        state.subscribe(gui::showState);

        // 2. Stato -> scansione. Pausa e resume non cambiano "active", quindi non riavviano la scansione;
        //    quando active diventa false, switchMap fa la dispose di quella in corso.
        state.map(s -> s == AppState.RUNNING || s == AppState.PAUSED)
                .distinctUntilChanged()
                .switchMap(active -> {
                    if (!active) {
                        return Observable.<PdfInfo>empty();
                    }
                    gui.resetTree();
                    return MyLib.getPdfInventoryStream(root, state, DEMO_INTERVAL_MILLIS)
                            .observeOn(EDT)
                            .doOnError(err -> System.err.println("Errore: " + err))
                            .onErrorComplete() // anche dopo un errore la GUI deve tornare utilizzabile
                            .doOnComplete(() -> scanFinished.onNext(true));
                })
                .subscribe(gui::addPdfToTree);

        // 3. Comandi e fine scansione -> stato: ogni evento è una funzione stato -> nuovo stato
        Observable<UnaryOperator<AppState>> onCommand = gui.getCommandStream().map(cmd -> s -> nextState(s, cmd));
        Observable<UnaryOperator<AppState>> onFinished = scanFinished.map(f -> s -> AppState.IDLE);

        Observable.merge(onCommand, onFinished)
                .scan(AppState.IDLE, (current, transition) -> transition.apply(current))
                .distinctUntilChanged()
                .subscribe(state::onNext);
    }

    private static AppState nextState(AppState current, UserCommand cmd) {
        return switch (cmd) {
            case START_OR_PAUSE -> current == AppState.RUNNING ? AppState.PAUSED : AppState.RUNNING;
            case STOP -> AppState.STOPPED;
        };
    }
}
