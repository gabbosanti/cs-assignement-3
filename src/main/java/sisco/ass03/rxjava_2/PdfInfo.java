package sisco.ass03.rxjava_2;

import java.nio.file.Path;

// Modello semplice per un PDF trovato dalla libreria MyLib
public record PdfInfo(String name, Path location, int pages) {
    @Override
    public String toString() {
        return name + " (" + pages + " pages)";
    }
}