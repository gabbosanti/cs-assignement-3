package sisco.ass03.rxjava_2;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.schedulers.Schedulers;
import io.reactivex.rxjava3.subjects.BehaviorSubject;
import io.reactivex.rxjava3.subjects.PublishSubject;

import javax.swing.*;
import javax.swing.tree.DefaultMutableTreeNode;
import javax.swing.tree.DefaultTreeModel;
import java.awt.*;
import java.io.File;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

public class InventoryGUI extends JFrame {

    // Stati possibili del processo (gestiti con BehaviorSubject)
    public enum AppState {
        IDLE, RUNNING, PAUSED, STOPPED
    }

    // Comandi utente (gestiti con PublishSubject)
    public enum UserCommand {
        START_OR_PAUSE, STOP
    }

    // Modello semplice per un PDF trovato dalla libreria MyLib
    public record PdfInfo(String name, Path location, int pages) {
        @Override
        public String toString() {
            return name + " (" + pages + " pages)";
        }
    }

    // Stream reattivi
    private final BehaviorSubject<AppState> stateSubject = BehaviorSubject.createDefault(AppState.IDLE);
    private final PublishSubject<UserCommand> commandSubject = PublishSubject.create();

    // Componenti Swing
    private final JButton startPauseButton;
    private final JButton stopButton;
    private final DefaultTreeModel treeModel;
    private final DefaultMutableTreeNode rootNode;
    private final JTree tree;

    // Mappa di supporto per costruire l'albero dinamicamente senza duplicare le cartelle
    private final Map<Path, DefaultMutableTreeNode> dirNodes = new HashMap<>();
    private final Path rootPath;

    public InventoryGUI(Path rootDirectory) {
        super("PDF Inventory - Reactive GUI");
        this.rootPath = rootDirectory.toAbsolutePath().normalize();

        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setSize(650, 480);
        setLocationRelativeTo(null);
        setLayout(new BorderLayout(10, 10));

        // 1. Area centrale: Albero delle directory e dei PDF
        rootNode = new DefaultMutableTreeNode(rootPath.toString());
        dirNodes.put(rootPath, rootNode);
        treeModel = new DefaultTreeModel(rootNode);
        tree = new JTree(treeModel);
        tree.setShowsRootHandles(true);

        JScrollPane scrollPane = new JScrollPane(tree);
        scrollPane.setBorder(BorderFactory.createEmptyBorder(10, 10, 0, 10));
        add(scrollPane, BorderLayout.CENTER);

        // 2. Area inferiore: Due pulsanti centrati (Start/Pause a sinistra, Stop a destra)
        JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.CENTER, 20, 12));
        startPauseButton = new JButton("Start");
        stopButton = new JButton("Stop");
        stopButton.setEnabled(false);

        buttonPanel.add(startPauseButton);
        buttonPanel.add(stopButton);
        add(buttonPanel, BorderLayout.SOUTH);

        // Collegamento bottoni -> PublishSubject
        startPauseButton.addActionListener(e -> commandSubject.onNext(UserCommand.START_OR_PAUSE));
        stopButton.addActionListener(e -> commandSubject.onNext(UserCommand.STOP));

        // Qui il BehaviorSubject si comporta come un Observable che spinge il nuovo state verso la GUI.
        stateSubject.subscribe( //OBSERVER implicito
                state -> SwingUtilities.invokeLater(() -> updateControlsForState(state)));
    }

    /**
     * Aggiorna il testo e l'abilitazione dei pulsanti in base allo stato corrente.
     */
    private void updateControlsForState(AppState state) {
        switch (state) {
            case IDLE, STOPPED -> {
                startPauseButton.setText("Start");
                startPauseButton.setEnabled(true);
                stopButton.setEnabled(false);
            }
            case RUNNING -> {
                startPauseButton.setText("Pause");
                startPauseButton.setEnabled(true);
                stopButton.setEnabled(true);
            }
            case PAUSED -> {
                startPauseButton.setText("Resume");
                startPauseButton.setEnabled(true);
                stopButton.setEnabled(true);
            }
        }
    }

    /**
     * Aggiunge dinamicamente un PDF all'albero nella posizione corretta rispetto alla directory radice.
     * Da chiamare quando l'Observable della libreria emette un nuovo PdfInfo.
     */
    public void addPdfToTree(PdfInfo pdf) {
        SwingUtilities.invokeLater(() -> {
            Path fileDir = pdf.location().toAbsolutePath().normalize().getParent();
            DefaultMutableTreeNode parentNode = getOrCreateDirNode(fileDir);

            DefaultMutableTreeNode pdfNode = new DefaultMutableTreeNode(pdf);
            treeModel.insertNodeInto(pdfNode, parentNode, parentNode.getChildCount());

            // Espande automaticamente il percorso per mostrare l'aggiornamento live
            tree.expandPath(new javax.swing.tree.TreePath(parentNode.getPath()));
        });
    }

    /**
     * Pulisce l'albero prima di una nuova scansione.
     */
    public void resetTree() {
        SwingUtilities.invokeLater(() -> {
            rootNode.removeAllChildren();
            dirNodes.clear();
            dirNodes.put(rootPath, rootNode);
            treeModel.reload();
        });
    }

    private DefaultMutableTreeNode getOrCreateDirNode(Path dir) {
        if (dir == null || !dir.startsWith(rootPath)) {
            return rootNode;
        }
        if (dirNodes.containsKey(dir)) {
            return dirNodes.get(dir);
        }

        // Ricorsione per assicurarsi che anche le cartelle intermedie esistano nell'albero
        DefaultMutableTreeNode parentNode = getOrCreateDirNode(dir.getParent());
        DefaultMutableTreeNode currentNode = new DefaultMutableTreeNode(dir.getFileName().toString());
        treeModel.insertNodeInto(currentNode, parentNode, parentNode.getChildCount());
        dirNodes.put(dir, currentNode);
        return currentNode;
    }

    public Observable<UserCommand> getCommandStream() {
        return commandSubject.hide();
    }

    public BehaviorSubject<AppState> getStateSubject() {
        return stateSubject;
    }

}