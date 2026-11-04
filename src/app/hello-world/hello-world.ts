import { Component } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';

@Component({
  selector: 'app-hello-world',
  standalone: true,
  imports: [MatButtonModule],
  templateUrl: './hello-world.html',
  styleUrl: './hello-world.css'
})
export class HelloWorldComponent { }